// SVG charts from probe-analysis.json files (no dependencies).
// usage: node charts.mjs <outDir> <probe-analysis.json> [more...]
import fs from 'node:fs';
import path from 'node:path';

const [outDir, ...files] = process.argv.slice(2);
const runs = files.flatMap((f) => JSON.parse(fs.readFileSync(f, 'utf8')));
fs.mkdirSync(outDir, { recursive: true });
const pick = (mode, rep, sendRate = 'default') => runs.find((r) => r.mode === mode && r.rep === rep && String(r.probe?.sendRate) === String(sendRate));
const C = { raw: '#888888', v3: '#3b7dd8', v4: '#d8573b', 'raw send20': '#2a9d5c', 'v4 send20': '#9b59b6' };
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');

function frame(w, h, title, xLabel, yLabel, xMax, yMax, yTicks) {
  const L = 60, R = 150, T = 30, B = 40;
  const X = (x) => L + (x / xMax) * (w - L - R);
  const Y = (y) => h - B - (y / yMax) * (h - T - B);
  let s = `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" font-family="sans-serif" font-size="11">`;
  s += `<rect width="100%" height="100%" fill="white"/><text x="${L}" y="18" font-size="13" font-weight="bold">${esc(title)}</text>`;
  for (const t of yTicks) s += `<line x1="${L}" x2="${w - R}" y1="${Y(t)}" y2="${Y(t)}" stroke="#eee"/><text x="${L - 6}" y="${Y(t) + 4}" text-anchor="end">${t}</text>`;
  for (let x = 0; x <= xMax; x += 5) s += `<text x="${X(x)}" y="${h - B + 15}" text-anchor="middle">${x}</text>`;
  s += `<line x1="${L}" x2="${L}" y1="${T}" y2="${h - B}" stroke="#333"/><line x1="${L}" x2="${w - R}" y1="${h - B}" y2="${h - B}" stroke="#333"/>`;
  s += `<text x="${(L + w - R) / 2}" y="${h - 6}" text-anchor="middle">${esc(xLabel)}</text><text x="14" y="${(T + h - B) / 2}" transform="rotate(-90 14 ${(T + h - B) / 2})" text-anchor="middle">${esc(yLabel)}</text>`;
  return { s, X, Y, legendX: w - R + 10 };
}
const line = (pts, X, Y, color, dash = '') => `<polyline fill="none" stroke="${color}" stroke-width="1.6" ${dash ? `stroke-dasharray="${dash}"` : ''} points="${pts.map(([x, y]) => `${X(x).toFixed(1)},${Y(y).toFixed(1)}`).join(' ')}"/>`;

// 1) send rate per second and 5 s moving average
{
  const sel = [['raw', pick('raw', 1)], ['v3', pick('v3', 1)], ['v4', pick('v4', 1)], ['raw send20', pick('raw', 1, 20)], ['v4 send20', pick('v4', 1, 20)]].filter(([, r]) => r);
  const xMax = 30;
  const f = frame(820, 320, 'Home -> VPS link rate at a 1 Mbps limit (join, view distance 8): 1 s bars as lines, 5 s average dashed', 'seconds since join', 'Mbps (TCP payload)', xMax, 1.2, [0, 0.25, 0.5, 0.75, 1, 1.2]);
  let s = f.s;
  sel.forEach(([name, r], i) => {
    const per = r.perSecMbps.slice(0, xMax);
    const ma = per.map((_, k) => { const w = per.slice(Math.max(0, k - 4), k + 1); return w.reduce((a, b) => a + b, 0) / w.length; });
    s += line(per.map((v, k) => [k + 1, v]), f.X, f.Y, C[name]);
    s += line(ma.map((v, k) => [k + 1, v]), f.X, f.Y, C[name], '4 3');
    s += `<rect x="${f.legendX}" y="${40 + i * 16}" width="12" height="3" fill="${C[name]}"/><text x="${f.legendX + 16}" y="${44 + i * 16}">${name}</text>`;
  });
  fs.writeFileSync(path.join(outDir, 'rate-1s-5s.svg'), s + '</svg>');
}

// 2) where bytes wait, every 250 ms, with chat round trips
function queueChart(r, file, title) {
  const keys = (r.mode === 'raw' || r.mode === 'vraw') ? ['paperSendQ', 'upRecvQ', 'shaperQ', 'linkOutQ', 'clientQ'] : ['paperSendQ', 'originRecvQ', 'tunnelSendQ', 'shaperQ', 'linkOutQ', 'clientQ'];
  const colors = ['#555555', '#e0a030', '#3b7dd8', '#d8573b', '#2a9d5c', '#9b59b6'];
  const xMax = 30;
  const f = frame(820, 340, title, 'seconds since join', 'queued bytes (KiB, stacked)', xMax, 1600, [0, 400, 800, 1200, 1600]);
  let s = f.s;
  const pts = r.series.filter((p) => p.t <= xMax);
  let base = pts.map(() => 0);
  keys.forEach((k, i) => {
    const top = pts.map((p, j) => base[j] + (p[k] ?? 0) / 1024);
    const poly = [...pts.map((p, j) => [p.t, top[j]]), ...pts.map((p, j) => [p.t, base[j]]).reverse()];
    s += `<polygon fill="${colors[i]}" fill-opacity="0.75" points="${poly.map(([x, y]) => `${f.X(x).toFixed(1)},${f.Y(Math.min(y, 1600)).toFixed(1)}`).join(' ')}"/>`;
    s += `<rect x="${f.legendX}" y="${40 + i * 16}" width="12" height="10" fill="${colors[i]}"/><text x="${f.legendX + 16}" y="${49 + i * 16}">${k}</text>`;
    base = top;
  });
  if (r.mode !== 'raw' && r.mode !== 'vraw') s += line(pts.filter((p) => p.fcnApp != null).map((p) => [p.t, p.fcnApp / 1024]), f.X, f.Y, '#000', '2 2') + `<text x="${f.legendX + 16}" y="${49 + keys.length * 16}">fcnApp (dashed)</text>`;
  // chat: a bar from send time to reply time, labelled with the RTT
  for (const c of r.chat) {
    if (c.rttMs == null || c.sentAt > xMax) continue;
    const y = f.Y(1500);
    s += `<line x1="${f.X(c.sentAt)}" x2="${f.X(Math.min(xMax, c.sentAt + c.rttMs / 1000))}" y1="${y}" y2="${y}" stroke="#000" stroke-width="3"/>`;
    if (c.rttMs > 200) s += `<text x="${f.X(c.sentAt)}" y="${y - 5}" font-size="10">${(c.rttMs / 1000).toFixed(1)} s</text>`;
  }
  s += `<text x="${f.X(0.3)}" y="${f.Y(1580)}" font-size="10">black bars: chat message from send to echo</text>`;
  if (r.loadMs) s += `<line x1="${f.X(r.loadMs / 1000)}" x2="${f.X(r.loadMs / 1000)}" y1="${f.Y(0)}" y2="${f.Y(1450)}" stroke="#000" stroke-dasharray="5 3"/><text x="${f.X(r.loadMs / 1000) + 3}" y="${f.Y(1400)}" font-size="10">last chunk</text>`;
  fs.writeFileSync(path.join(outDir, file), s + '</svg>');
}
for (const [m, sr, file] of [['raw', 'default', 'queues-raw.svg'], ['v4', 'default', 'queues-v4.svg'], ['raw', 20, 'queues-raw-send20.svg'], ['v4', 20, 'queues-v4-send20.svg']]) {
  const r = pick(m, 1, sr);
  if (r) queueChart(r, file, `Queued server->client bytes, ${m}, 1 Mbps${sr === 20 ? ', Paper chunk send rate 20/s' : ''} (250 ms samples)`);
}

// 3) chat RTT vs bytes queued in front of it
{
  const f = frame(620, 340, 'Chat RTT vs observed queued bytes at send time (1 Mbps)', 'observed queued bytes when sent (KiB)', 'RTT (s)', 1300, 12, [0, 2, 4, 6, 8, 10, 12]);
  let s = f.s;
  const modes = ['raw', 'v3', 'v4', 'v4-nocomp', 'v4-nocache'];
  const col = { raw: '#888', v3: '#3b7dd8', v4: '#d8573b', 'v4-nocomp': '#e0a030', 'v4-nocache': '#2a9d5c' };
  for (const r of runs.filter((x) => String(x.probe?.sendRate) === 'default')) {
    for (const c of r.chat) if (c.rttMs != null && c.observedQueueBytes != null) s += `<circle cx="${f.X(Math.min(1300, c.observedQueueBytes / 1024))}" cy="${f.Y(Math.min(12, c.rttMs / 1000))}" r="3.5" fill="${col[r.mode]}" fill-opacity="0.7"/>`;
  }
  s += line([[0, 0], [1300, (1300 * 1024) / 125000]], f.X, f.Y, '#000', '4 3');
  modes.forEach((m, i) => { s += `<circle cx="${f.legendX + 5}" cy="${44 + i * 16}" r="4" fill="${col[m]}"/><text x="${f.legendX + 14}" y="${48 + i * 16}">${m}</text>`; });
  s += `<text x="${f.legendX}" y="${48 + 5 * 16}">dashed: queue / 125 kB/s</text>`;
  fs.writeFileSync(path.join(outDir, 'chat-vs-queue.svg'), s + '</svg>');
}
console.log(`charts in ${outDir}`);
