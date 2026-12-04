// Aggregates results/*-r*.json into a markdown table (median and min-max over repetitions).
import fs from 'node:fs';
import path from 'node:path';

const dir = path.resolve(path.dirname(new URL(import.meta.url).pathname), '../results');
const files = fs.readdirSync(dir).filter((f) => /^(raw|fcn)-.*-r\d+\.json$/.test(f));
const groups = {};
for (const f of files) {
  const r = JSON.parse(fs.readFileSync(path.join(dir, f), 'utf8'));
  const key = `${r.mode === 'raw' ? 'FCNなし' : r.chunking === 'cdc' ? `CDC ${r.chunk/1024}K` : `固定 ${r.chunk/1024}K`}|${r.threshold === '-1' ? '非圧縮' : '圧縮'}`;
  (groups[key] ??= []).push(summarizeRun(r, f));
}

function num(x) { return Number(x ?? 0); }
function summarizeRun(r, file) {
  const t = { down: 0, up: 0, payloadDown: 0, payloadUp: 0, gwHits: 0, gwChunks: 0, orHits: 0, orChunks: 0,
    chatRtts: [], loginMs: [], reconMs: [] };
  for (const [name, s] of Object.entries(r.scenarios)) {
    for (const g of s.gatewaySessions) { t.up += num(g.tunnel_written); t.payloadUp += num(g.payload_sent); t.gwHits += num(g.hits); t.gwChunks += num(g.chunks); }
    for (const o of s.originSessions) { t.down += num(o.tunnel_written); t.payloadDown += num(o.payload_recv); t.orHits += num(o.hits); t.orChunks += num(o.chunks); }
    if (name === 'login_logout') t.loginMs.push(s.info.loginMs);
    if (name === 'reconnect_same_place') t.reconMs.push(s.info.loginMs);
    if (name === 'chat_inventory') t.chatRtts.push(...(s.info.chatRttMs ?? []));
  }
  const cpu = {}, rss = {};
  for (const k of ['gateway', 'origin']) {
    const v = (r.samples?.[k] ?? []);
    cpu[k] = v.length ? v.reduce((a, b) => a + b.cpu, 0) / v.length : NaN;
    rss[k] = v.length ? Math.max(...v.map((x) => x.rssKB)) / 1024 : NaN;
  }
  return { file, ...t, cpu, rss };
}

const med = (a) => { const s = [...a].filter((x) => Number.isFinite(x)).sort((x, y) => x - y); if (!s.length) return NaN; const m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const mm = (a) => `${Math.min(...a).toFixed(0)}–${Math.max(...a).toFixed(0)}`;
const pct = (x) => Number.isFinite(x) ? `${x.toFixed(1)}%` : '—';

const order = Object.keys(groups).sort();
const rawKey = (suffix) => Object.keys(groups).find((k) => k.startsWith('FCNなし|') && k.endsWith(suffix));
const lines = [];
lines.push('| 条件 | 圧縮 | n | 自宅→VPS 転送量 (median, B) [範囲] | VPS→自宅 転送量 (median, B) [範囲] | 自宅→VPS 削減率 | VPS→自宅 削減率 | 自宅→VPS ヒット率 | VPS→自宅 ヒット率 | チャットRTT中央値 (ms) | ログイン時間中央値 (ms) | 再接続時間中央値 (ms) | GW CPU平均% / RSS最大MB | Origin CPU平均% / RSS最大MB |');
lines.push('|---|---|---|---|---|---|---|---|---|---|---|---|---|---|');
for (const key of order) {
  const [label, comp] = key.split('|');
  const runs = groups[key];
  const base = groups[rawKey(`|${comp}`)];
  const down = runs.map((r) => r.down), up = runs.map((r) => r.up);
  const bDown = base ? med(base.map((r) => r.down)) : NaN, bUp = base ? med(base.map((r) => r.up)) : NaN;
  const hitD = (runs.reduce((a, r) => a + r.orHits, 0) / Math.max(1, runs.reduce((a, r) => a + r.orChunks, 0))) * 100;
  const hitU = (runs.reduce((a, r) => a + r.gwHits, 0) / Math.max(1, runs.reduce((a, r) => a + r.gwChunks, 0))) * 100;
  lines.push(`| ${label} | ${comp} | ${runs.length} | ${med(down).toFixed(0)} [${mm(down)}] | ${med(up).toFixed(0)} [${mm(up)}] | ${label === 'FCNなし' ? '—' : pct(100 * (1 - med(down) / bDown))} | ${label === 'FCNなし' ? '—' : pct(100 * (1 - med(up) / bUp))} | ${label === 'FCNなし' ? '—' : pct(hitD)} | ${label === 'FCNなし' ? '—' : pct(hitU)} | ${med(runs.flatMap((r) => r.chatRtts)).toFixed(1)} | ${med(runs.flatMap((r) => r.loginMs)).toFixed(0)} | ${med(runs.flatMap((r) => r.reconMs)).toFixed(0)} | ${med(runs.map((r) => r.cpu.gateway)).toFixed(1)} / ${med(runs.map((r) => r.rss.gateway)).toFixed(0)} | ${med(runs.map((r) => r.cpu.origin)).toFixed(1)} / ${med(runs.map((r) => r.rss.origin)).toFixed(0)} |`);
}
const out = lines.join('\n');
fs.writeFileSync(path.join(dir, 'summary.md'), out + '\n');
console.log(out);
