// Compares FCN v3 runs with the earlier raw / v2 runs on the same scenarios.
// Reads results/*.json (never modifies them) and writes results/summary-v3.md.
import fs from 'node:fs';
import path from 'node:path';

const dir = path.resolve(path.dirname(new URL(import.meta.url).pathname), '../results');
const files = fs.readdirSync(dir).filter((f) => /^(raw|fcn|v3|v4)-.*-r\d+\.json$/.test(f));

const num = (x) => Number(x ?? 0);
function label(r) {
  if (r.mode === 'raw') return 'FCNなし';
  if (r.mode === 'v3') return `v3 CDC ${r.chunk / 1024}K`;
  if (r.mode === 'v4') return `v4 ${r.chunk / 1024}K`;
  return r.chunking === 'cdc' ? `v2 CDC ${r.chunk / 1024}K` : `v2 固定 ${r.chunk / 1024}K`;
}

function summarizeRun(r) {
  const t = { down: 0, up: 0, payloadDown: 0, payloadUp: 0, chatRtts: [], loginMs: [], reconMs: [] };
  for (const [name, s] of Object.entries(r.scenarios)) {
    for (const g of s.gatewaySessions) t.up += num(g.tunnel_written);
    for (const o of s.originSessions) t.down += num(o.tunnel_written);
    if (name === 'login_logout') t.loginMs.push(s.info.loginMs);
    if (name === 'reconnect_same_place') t.reconMs.push(s.info.loginMs);
    if (name === 'chat_inventory') t.chatRtts.push(...(s.info.chatRttMs ?? []));
  }
  const cpu = {}, rss = {};
  for (const k of ['gateway', 'origin']) {
    const v = r.samples?.[k] ?? [];
    cpu[k] = v.length ? v.reduce((a, b) => a + b.cpu, 0) / v.length : NaN;
    rss[k] = v.length ? Math.max(...v.map((x) => x.rssKB)) / 1024 : NaN;
  }
  return { ...t, cpu, rss };
}

const groups = {};
for (const f of files) {
  const r = JSON.parse(fs.readFileSync(path.join(dir, f), 'utf8'));
  const key = `${label(r)}|${r.threshold === '-1' ? '非圧縮' : '圧縮'}`;
  (groups[key] ??= []).push(summarizeRun(r));
}

const med = (a) => { const s = a.filter(Number.isFinite).sort((x, y) => x - y); if (!s.length) return NaN; const m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const pct = (x) => (Number.isFinite(x) ? `${x.toFixed(1)}%` : '—');
const order = Object.keys(groups).sort((a, b) => a.split('|')[1].localeCompare(b.split('|')[1]) || a.localeCompare(b));

const lines = [
  '| 方式 | MC圧縮 | n | 自宅→VPS (B) | VPS→自宅 (B) | 自宅→VPS 削減率 | VPS→自宅 削減率 | チャットRTT中央値 ms | ログイン ms | GW CPU% / RSS MB | Origin CPU% / RSS MB |',
  '|---|---|---|---|---|---|---|---|---|---|---|',
];
for (const key of order) {
  const [name, comp] = key.split('|');
  const runs = groups[key];
  const base = groups[`FCNなし|${comp}`];
  const d = med(runs.map((r) => r.down)), u = med(runs.map((r) => r.up));
  const bd = base ? med(base.map((r) => r.down)) : NaN, bu = base ? med(base.map((r) => r.up)) : NaN;
  const isBase = name === 'FCNなし';
  lines.push(`| ${name} | ${comp} | ${runs.length} | ${d.toFixed(0)} | ${u.toFixed(0)} | ${isBase ? '—' : pct(100 * (1 - d / bd))} | ${isBase ? '—' : pct(100 * (1 - u / bu))} | ${med(runs.flatMap((r) => r.chatRtts)).toFixed(1)} | ${med(runs.flatMap((r) => r.loginMs)).toFixed(0)} | ${med(runs.map((r) => r.cpu.gateway)).toFixed(1)} / ${med(runs.map((r) => r.rss.gateway)).toFixed(0)} | ${med(runs.map((r) => r.cpu.origin)).toFixed(1)} / ${med(runs.map((r) => r.rss.origin)).toFixed(0)} |`);
}
const out = lines.join('\n') + '\n\n削減率は同じ MC 圧縮設定の FCNなし（中央値）との比較。正の値が削減、負の値が増加。\n';
fs.writeFileSync(path.join(dir, 'summary-v3.md'), out);
console.log(out);
