// Summarize sendrate runs (run.mjs --plan sendrate): per Paper chunk send
// rate and mode, the chunk load time, home->VPS bytes, and chat / "/give"
// round trips while loading and overall. Max queued bytes come from the
// 250 ms socket/shaper samples (see probe-analyze.mjs); "queue s" divides
// them by the link rate, i.e. how long a new packet behind them would wait.
// usage: node sendrate-analyze.mjs <campaign dir>
import fs from 'node:fs';
import path from 'node:path';

const dir = process.argv[2];
const P = { paper: 25610, gateway: 25587, origin: 17710, shaperRaw: 25620, shaperTunnel: 17720 };
const runs = fs.readdirSync(path.join(dir, 'runs')).filter((f) => f.endsWith('.json')).map((f) => JSON.parse(fs.readFileSync(path.join(dir, 'runs', f), 'utf8')));

const pct = (a, p) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)]; };
const med = (a) => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y); const m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
function queued(sample, fcn) {
  const n = sample.net ?? [];
  const sum = (pred, k) => n.filter(pred).reduce((a, x) => a + x[k], 0);
  let q = sum((x) => x.local === P.paper, 'sendQ') + (sample.shaper?.queuedDown ?? 0);
  if (fcn) q += sum((x) => x.remote === P.paper, 'recvQ') + sum((x) => x.local === P.origin, 'sendQ') + sum((x) => x.remote === P.origin, 'recvQ') + sum((x) => x.local === P.shaperTunnel, 'sendQ') + sum((x) => x.remote === P.shaperTunnel, 'recvQ');
  else q += sum((x) => x.remote === P.paper, 'recvQ') + sum((x) => x.local === P.shaperRaw, 'sendQ');
  return q;
}

const rows = [];
for (const r of runs) {
  const st = r.steps?.[0];
  if (!st || !r.probe) continue;
  const t0 = st.t0 ?? r.timeline?.[0]?.t;
  const loadMs = st.info?.chunks?.lastMs ?? null;
  const split = (samples) => {
    const all = (samples ?? []).filter((c) => c.rtt != null).map((c) => c.rtt);
    const during = (samples ?? []).filter((c) => c.rtt != null && loadMs != null && c.t - t0 <= loadMs).map((c) => c.rtt);
    const lost = (samples ?? []).filter((c) => c.rtt == null).length;
    return { n: all.length, lost, p50: pct(all, 50), p95: pct(all, 95), p99: pct(all, 99), max: all.length ? Math.max(...all) : null, loadN: during.length, loadP50: pct(during, 50), loadMax: during.length ? Math.max(...during) : null };
  };
  const fcn = r.mode !== 'raw' && r.mode !== 'vraw';
  const maxQ = Math.max(0, ...(r.timeline ?? []).map((s) => queued(s, fcn)));
  rows.push({
    sendRate: String(r.probe.sendRate), value: r.probe.sendRateValue, mode: r.mode, rep: r.rep, error: r.error ?? null,
    loadMs, chunks: st.info?.chunks?.count ?? null, linkBytes: st.wire?.down ?? null,
    chat: split(st.info?.chat?.samples), give: split(st.info?.give?.samples),
    maxQueueBytes: maxQ, maxQueueS: r.rate ? maxQ / r.rate : null,
  });
}
rows.sort((a, b) => (a.value ?? 1e9) - (b.value ?? 1e9) || a.mode.localeCompare(b.mode) || a.rep - b.rep);
fs.writeFileSync(path.join(dir, 'sendrate-analysis.json'), JSON.stringify(rows, null, 1));

// per (send rate, mode): median over reps of each run's numbers, plus pooled percentiles
const groups = new Map();
for (const x of rows) { const k = `${x.sendRate}|${x.mode}`; if (!groups.has(k)) groups.set(k, []); groups.get(k).push(x); }
const f1 = (v, d = 1) => (v == null ? '–' : Number(v).toFixed(d));
const out = ['| send rate | mode | runs | load s (median, min–max) | chunks | home→VPS MB | chat p50 / p95 / p99 / max ms | chat during load max ms | /give p50 / p95 / max ms | lost (chat/give) | max queue KiB (≈ s at 1 Mbps) |', '|---|---|---|---|---|---|---|---|---|---|---|'];
for (const [k, xs] of groups) {
  const [sr, mode] = k.split('|');
  const ok = xs.filter((x) => !x.error);
  const loads = ok.map((x) => x.loadMs / 1000);
  const pool = (key) => ok.flatMap((x) => { const r = runs.find((y) => y.mode === x.mode && y.rep === x.rep && String(y.probe?.sendRate) === x.sendRate); return (r.steps[0].info?.[key]?.samples ?? []).filter((c) => c.rtt != null).map((c) => c.rtt); });
  const chat = pool('chat');
  const give = pool('give');
  const q = ok.map((x) => x.maxQueueBytes);
  out.push(`| ${sr} | ${mode} | ${ok.length}${xs.length > ok.length ? ` (+${xs.length - ok.length} failed)` : ''} | ${f1(med(loads))} (${f1(Math.min(...loads))}–${f1(Math.max(...loads))}) | ${med(ok.map((x) => x.chunks))} | ${f1(med(ok.map((x) => x.linkBytes / 1e6)), 2)} | ${pct(chat, 50)} / ${pct(chat, 95)} / ${pct(chat, 99)} / ${Math.max(...chat)} | ${Math.max(...ok.map((x) => x.chat.loadMax ?? 0))} | ${pct(give, 50)} / ${pct(give, 95)} / ${Math.max(...give)} | ${ok.reduce((a, x) => a + x.chat.lost, 0)}/${ok.reduce((a, x) => a + x.give.lost, 0)} | ${f1(med(q) / 1024, 0)} (${f1(med(q) / 125000, 1)} s) |`);
}
fs.writeFileSync(path.join(dir, 'sendrate-summary.md'), out.join('\n') + '\n');
console.log(out.join('\n'));
