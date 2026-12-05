// Analyze probe runs (run.mjs --plan probe): where server->client data waits
// on a slow link, sampled every 250 ms, and how that relates to chat delay.
//
// Observable queues (bytes):
//   paperSendQ   kernel send buffer of Paper's socket (Netty's own outbound
//                buffer inside the JVM is NOT observable from outside)
//   originRecvQ  kernel receive buffer of fcn-origin's socket from Paper (FCN)
//   tunnelSendQ  kernel send buffer origin->shaper (FCN) / upRecvQ for RAW
//   shaperQ      the shaper's own queue (the "router buffer", <= 50 ms of rate)
//   linkOutQ     kernel buffers after the shaper (toward gateway / bot)
//   clientQ      gateway->bot and bot receive buffers
//   fcnApp       FCN only: app bytes read by origin minus app bytes written
//                by gateway (= everything inside FCN, its sockets and the shaper)
// usage: node probe-analyze.mjs <campaign dir> [out.json]
import fs from 'node:fs';
import path from 'node:path';

const dir = process.argv[2];
const P = { paper: 25610, gateway: 25587, origin: 17710, shaperRaw: 25620, shaperTunnel: 17720 };
const runs = fs.readdirSync(path.join(dir, 'runs')).filter((f) => f.endsWith('.json')).map((f) => JSON.parse(fs.readFileSync(path.join(dir, 'runs', f), 'utf8')));

function queues(sample, fcn) {
  const n = sample.net;
  const sum = (pred, k) => n.filter(pred).reduce((a, x) => a + x[k], 0);
  const q = {
    paperSendQ: sum((x) => x.local === P.paper, 'sendQ'),
    shaperQ: sample.shaper?.queuedDown ?? 0,
  };
  if (fcn) {
    q.originRecvQ = sum((x) => x.remote === P.paper, 'recvQ');
    q.tunnelSendQ = sum((x) => x.local === P.origin, 'sendQ') + sum((x) => x.remote === P.origin, 'recvQ');
    q.linkOutQ = sum((x) => x.local === P.shaperTunnel, 'sendQ') + sum((x) => x.remote === P.shaperTunnel, 'recvQ');
    q.clientQ = sum((x) => x.local === P.gateway, 'sendQ') + sum((x) => x.remote === P.gateway, 'recvQ');
    q.fcnApp = sample.originAppIn != null && sample.gatewayAppOut != null ? sample.originAppIn - sample.gatewayAppOut : null;
  } else {
    q.upRecvQ = sum((x) => x.remote === P.paper, 'recvQ');
    q.linkOutQ = sum((x) => x.local === P.shaperRaw, 'sendQ');
    q.clientQ = sum((x) => x.remote === P.shaperRaw, 'recvQ');
  }
  return q;
}

const out = [];
for (const r of runs) {
  const tl = r.timeline ?? [];
  if (!tl.length) continue;
  const st = r.steps[0];
  const t0 = tl[0].t;
  const series = tl.map((s) => ({ t: (s.t - t0) / 1000, down: s.shaper?.down ?? 0, q: queues(s, r.mode !== 'raw' && r.mode !== 'vraw') }));
  // per-second link rate and 5 s moving average (home -> VPS direction)
  const perSec = [];
  for (let sec = 1; sec <= Math.ceil(series[series.length - 1].t); sec++) {
    const a = series.filter((x) => x.t <= sec - 1).pop() ?? series[0];
    const b = series.filter((x) => x.t <= sec).pop();
    perSec.push(((b.down - a.down) * 8) / 1e6);
  }
  const ma5 = perSec.map((_, i) => { const w = perSec.slice(Math.max(0, i - 4), i + 1); return w.reduce((x, y) => x + y, 0) / w.length; });
  const maxQ = {};
  for (const s of series) for (const [k, v] of Object.entries(s.q)) if (v != null) maxQ[k] = Math.max(maxQ[k] ?? 0, v);
  // chat samples: queued bytes in front of the reply when the message was sent
  const chat = (st.info?.chat?.samples ?? []).map((c) => {
    const at = series.filter((x) => x.t <= (c.t - tl[0].t) / 1000).pop();
    const total = at ? Object.entries(at.q).filter(([k]) => k !== 'fcnApp').reduce((a, [, v]) => a + (v ?? 0), 0) : null;
    return { sentAt: +((c.t - tl[0].t) / 1000).toFixed(2), rttMs: c.rtt, observedQueueBytes: total, fcnApp: at?.q.fcnApp ?? null, predictedMs: total != null ? Math.round((total / r.rate) * 1000) : null };
  });
  const batches = st.info?.trace?.batches ?? [];
  out.push({
    mode: r.mode, rep: r.rep, rate: r.rate, probe: r.probe,
    loadMs: st.info?.chunks?.lastMs, chunks: st.info?.chunks?.count, linkBytes: st.wire.down,
    appBytes: st.origin?.tunnel?.AppIn ?? st.wire.down,
    avgMbpsWhileLoading: st.info?.chunks?.lastMs ? (st.wire.down * 8) / (st.info.chunks.lastMs * 1000) : null,
    peak1sMbps: Math.max(...perSec), peak5sMbps: Math.max(...ma5),
    maxQueueBytes: maxQ,
    chat, timeouts: st.info?.chat?.timeouts,
    batchSizes: batches.map((b) => b.size),
    perSecMbps: perSec.map((x) => +x.toFixed(3)),
    series: series.map((s) => ({ t: +s.t.toFixed(2), ...s.q })),
  });
}
const dst = process.argv[3] ?? path.join(dir, 'probe-analysis.json');
fs.writeFileSync(dst, JSON.stringify(out, null, 1));
for (const o of out) {
  const rtts = o.chat.map((c) => c.rttMs).filter((x) => x != null);
  console.log(`${o.mode} rep${o.rep} send-rate=${o.probe?.sendRate} qmax=${o.probe?.shaperQmax}: load ${o.loadMs} ms, link ${o.linkBytes} B (app ${o.appBytes}), avg ${o.avgMbpsWhileLoading?.toFixed(2)} Mbps, peak1s ${o.peak1sMbps.toFixed(2)}, peak5s ${o.peak5sMbps.toFixed(2)}`);
  console.log(`   max queue bytes ${JSON.stringify(o.maxQueueBytes)}`);
  console.log(`   chat (sentAt s: rtt ms / observed queue B -> predicted ms): ${o.chat.slice(0, 12).map((c) => `${c.sentAt}:${c.rttMs}/${c.observedQueueBytes}->${c.predictedMs}`).join('  ')}`);
  console.log(`   timeouts ${o.timeouts}, max rtt ${Math.max(...rtts)}, batch sizes first 12: ${o.batchSizes.slice(0, 12).join(',')}`);
}
