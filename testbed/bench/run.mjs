// Real-protocol Minecraft benchmark for FCN.
//
// Starts (only processes this script spawns):
//   - a Paper 1.21.11 test server on 127.0.0.1:25600 (testbed/server)
//   - fcn-origin on 127.0.0.1:17700 and fcn-gateway on 127.0.0.1:25577
// Then drives mineflayer bots (real Minecraft protocol, offline mode) through
// the gateway. Every client connection becomes one FCN session, and the gateway
// and origin log one report per session. The script stops only what it started.
//
// usage: node bench/run.mjs --mode raw|fcn --chunking fixed|cdc --threshold 256|-1 --out FILE

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import mineflayer from 'mineflayer';
import * as disk from './diskguard.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const TESTBED = path.join(ROOT, 'testbed');
const SERVER_DIR = path.join(TESTBED, 'server');
const RUN_DIR = path.join(TESTBED, 'runs');

const MC_PORT = 25600;
const GW_PORT = 25577;
const ORIGIN_PORT = 17700;
const VERSION = '1.21.11';

// ---------- args ----------
const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => {
  if (a.startsWith('--')) acc.push([a.slice(2), all[i + 1]]);
  return acc;
}, []));
const MODE = args.mode ?? 'fcn';
const CHUNKING = args.chunking ?? 'fixed';
const THRESHOLD = args.threshold ?? '256';
const CHUNK = Number(args.chunk ?? 16384);
const DUMP = args.dump ?? null; // optional: record server->origin bytes for analysis
const TARGET_PORT = DUMP ? 25601 : MC_PORT;
const OUT = args.out ?? path.join(TESTBED, 'results', `${MODE}-${CHUNKING}-c${CHUNK}-t${THRESHOLD}.json`);
if (!['raw', 'fcn', 'v3', 'v4'].includes(MODE)) throw new Error('--mode must be raw, fcn, v3 or v4');
if (!['fixed', 'cdc'].includes(CHUNKING)) throw new Error('--chunking must be fixed or cdc');

const tag = `${MODE}-${CHUNKING}-c${CHUNK}-t${THRESHOLD}-${Date.now()}`;
// Refuse to start without 10 GiB free (the Mac also runs a production server).
console.error(`[${tag}] free disk ${disk.checkStart(ROOT).toFixed(2)} GiB`);
fs.mkdirSync(RUN_DIR, { recursive: true });
fs.mkdirSync(path.dirname(OUT), { recursive: true });

// ---------- owned child processes ----------
const children = [];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function portFree(port) {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.once('error', () => resolve(false));
    s.listen(port, '127.0.0.1', () => s.close(() => resolve(true)));
  });
}

async function waitLog(role, text, timeoutMs) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (logs[role].some((e) => e.line.includes(text))) return;
    await sleep(100);
  }
  throw new Error(`${role} did not log "${text}"`);
}

async function waitPort(port, timeoutMs) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const ok = await new Promise((resolve) => {
      const c = net.connect(port, '127.0.0.1');
      c.once('connect', () => { c.destroy(); resolve(true); });
      c.once('error', () => resolve(false));
    });
    if (ok) return;
    await sleep(200);
  }
  throw new Error(`port ${port} did not open`);
}

// ---------- configs ----------
function writeConfigs() {
  const dir = path.join(RUN_DIR, tag);
  fs.mkdirSync(dir, { recursive: true });
  const gwChunking = MODE === 'fcn' ? `chunking: "${CHUNKING}"` : '';
  if (MODE === 'v3' || MODE === 'v4') {
    // v3/v4: one multiplexed tunnel; chunk_size is each sender's CDC average.
    const gw3 = `gateway:
  listen: "127.0.0.1:${GW_PORT}"
  origin_addr: "127.0.0.1:${ORIGIN_PORT}"
  mode: "${MODE}"
  chunk_size: ${CHUNK}
  cache_bytes: 67108864
`;
    const or3 = `origin:
  listen: "127.0.0.1:${ORIGIN_PORT}"
  target_addr: "127.0.0.1:${TARGET_PORT}"
  chunk_size: ${CHUNK}
  cache_bytes: 67108864
`;
    const gw = path.join(dir, 'gateway.yaml');
    const or = path.join(dir, 'origin.yaml');
    fs.writeFileSync(gw, gw3);
    fs.writeFileSync(or, or3);
    return { dir, gw, or };
  }
  const gwCfg = `gateway:
  listen: "127.0.0.1:${GW_PORT}"
  origin_addr: "127.0.0.1:${ORIGIN_PORT}"
  mode: "${MODE}"
  chunk_size: ${CHUNK}
  ${gwChunking}
  cache_bytes: 67108864
  window: 1024
`;
  const orCfg = `origin:
  listen: "127.0.0.1:${ORIGIN_PORT}"
  target_addr: "127.0.0.1:${TARGET_PORT}"
  cache_bytes: 67108864
`;
  const gw = path.join(dir, 'gateway.yaml');
  const or = path.join(dir, 'origin.yaml');
  fs.writeFileSync(gw, gwCfg);
  fs.writeFileSync(or, orCfg);
  return { dir, gw, or };
}

function writeServerProperties() {
  fs.writeFileSync(path.join(SERVER_DIR, 'server.properties'), `server-port=${MC_PORT}
online-mode=false
server-ip=127.0.0.1
level-name=bench-world
level-type=minecraft:normal
gamemode=creative
difficulty=peaceful
spawn-monsters=false
spawn-animals=false
spawn-npcs=false
spawn-protection=0
view-distance=6
simulation-distance=4
max-players=12
enable-rcon=false
enable-query=false
network-compression-threshold=${THRESHOLD}
white-list=false
enforce-whitelist=false
`);
  fs.writeFileSync(path.join(SERVER_DIR, 'eula.txt'), 'eula=true\n');
}

// ---------- processes ----------
const logs = { gateway: [], origin: [] };
const samples = { gateway: [], origin: [] };
let paper;
let gw;
let origin;

function track(name, proc) {
  children.push({ name, proc });
  proc.stderr?.on('data', (d) => {
    for (const line of d.toString().split('\n')) if (line) logs[name]?.push({ t: Date.now(), line });
  });
  return proc;
}

function startPaper() {
  paper = spawn('/opt/homebrew/opt/openjdk@21/bin/java', ['-Xms1G', '-Xmx1G', '-jar', 'paper.jar', '--nogui'], {
    cwd: SERVER_DIR,
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  children.push({ name: 'paper', proc: paper });
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('paper did not start in 180s')), 180000);
    paper.stdout.on('data', (d) => {
      if (/Done \(/.test(d.toString())) { clearTimeout(t); resolve(); }
    });
    paper.on('exit', (code) => reject(new Error(`paper exited early: ${code}`)));
  });
}

function console_(cmd) {
  paper.stdin.write(cmd + '\n');
}

function startFCN(cfgPath, name, bin) {
  const p = spawn(bin, ['-c', cfgPath], { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] });
  return track(name, p);
}

const timers = [];
function sample(pid, name) {
  const timer = setInterval(() => {
    const out = spawn('ps', ['-o', '%cpu=,rss=', '-p', String(pid)]);
    let buf = '';
    out.stdout.on('data', (d) => { buf += d; });
    out.on('close', () => {
      const [cpu, rss] = buf.trim().split(/\s+/).map(Number);
      if (!Number.isNaN(cpu)) samples[name].push({ t: Date.now(), cpu, rssKB: rss });
    });
  }, 500);
  timers.push(timer);
  return timer;
}

async function stopAll() {
  for (const { name, proc } of children.reverse()) {
    if (proc.exitCode !== null || proc.signalCode !== null) continue;
    if (name === 'paper') {
      console_('stop');
      await Promise.race([new Promise((r) => proc.once('exit', r)), sleep(40000)]);
    }
    if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGTERM');
    await Promise.race([new Promise((r) => proc.once('exit', r)), sleep(5000)]);
    if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGKILL');
  }
}

// ---------- session log parsing ----------
function parseSessions(entries, fromT, toT) {
  const out = [];
  for (const { t, line } of entries) {
    if (t < fromT || t > toT) continue;
    if (!line.includes('msg=session')) continue;
    const kv = { receivedAt: t };
    for (const m of line.matchAll(/(\w+)=("[^"]*"|\S+)/g)) kv[m[1]] = m[2].replace(/^"|"$/g, '');
    out.push(kv);
  }
  return out;
}

// ---------- bot helpers ----------
const sessionsSeen = { gateway: 0, origin: 0 };

async function connect(username) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const bot = mineflayer.createBot({
      host: '127.0.0.1',
      port: GW_PORT,
      username,
      version: VERSION,
      auth: 'offline',
      hideErrors: false,
    });
    bot.loginMs = null;
    bot.ended = false;
    bot.once('end', () => { bot.ended = true; });
    bot.ended = false;
    bot.once('end', () => { bot.ended = true; });
    bot.once('spawn', () => { bot.loginMs = Date.now() - started; resolve(bot); });
    bot.once('kicked', (reason) => reject(new Error(`kicked ${username}: ${JSON.stringify(reason)}`)));
    bot.once('error', reject);
  });
}

function quit(bot) {
  return new Promise((resolve) => {
    if (bot.ended) return resolve();
    bot.once('end', resolve);
    bot.quit();
  });
}

async function op(name) {
  console_(`op ${name}`);
  await sleep(300);
}

async function tpTo(name, x, y, z) {
  console_(`tp ${name} ${x} ${y} ${z}`);
  await sleep(1200);
}

async function walk(bot, ms) {
  const end = Date.now() + ms;
  bot.setControlState('forward', true);
  let i = 0;
  while (Date.now() < end) {
    bot.look((i++ * 0.9) % (Math.PI * 2), 0, true);
    await sleep(700);
  }
  bot.setControlState('forward', false);
}

// Ground level near the spawn point, found after the bot falls onto terrain.
async function settle(bot, name) {
  const { x, z } = bot.entity.position;
  await tpTo(name, Math.floor(x), 150, Math.floor(z));
  await sleep(2500);
  return { x: Math.floor(bot.entity.position.x), y: Math.floor(bot.entity.position.y), z: Math.floor(bot.entity.position.z) };
}

// ---------- scenarios ----------
// Each returns the number of FCN sessions it creates.
const scenarios = [];
function scenario(name, expectedSessions, fn) {
  scenarios.push({ name, expectedSessions, fn });
}

scenario('warmup_chunks', 1, async (r) => {
  const bot = await connect('warm');
  await op('warm');
  await tpTo('warm', 300, 150, 300);
  await sleep(6000);
  await quit(bot);
  return r;
});

scenario('login_logout', 1, async () => {
  const bot = await connect('login1');
  const loginMs = bot.loginMs;
  await sleep(1000);
  await quit(bot);
  return { loginMs };
});

scenario('reconnect_same_place', 2, async () => {
  let bot = await connect('recon1');
  await op('recon1');
  const spot = await settle(bot, 'recon1');
  await quit(bot);
  await sleep(1000);
  bot = await connect('recon1');
  const loginMs = bot.loginMs;
  await op('recon1');
  await tpTo('recon1', spot.x, spot.y, spot.z);
  await sleep(2000);
  await quit(bot);
  return { loginMs, spot };
});

scenario('chunk_load_reload', 1, async () => {
  const bot = await connect('chunk1');
  await op('chunk1');
  await tpTo('chunk1', 320, 150, 320);
  await sleep(4000);
  await tpTo('chunk1', 0, 150, 0);
  await sleep(4000);
  await quit(bot);
});

scenario('movement', 1, async () => {
  const bot = await connect('move1');
  await sleep(1500);
  await walk(bot, 7000);
  await quit(bot);
});

scenario('multi_client', 4, async () => {
  const names = ['mc1', 'mc2', 'mc3', 'mc4'];
  const bots = await Promise.all(names.map((n) => connect(n)));
  await Promise.all(bots.map((b) => walk(b, 6000)));
  await Promise.all(bots.map((b) => quit(b)));
});

scenario('block_place_break', 1, async () => {
  const bot = await connect('build1');
  await op('build1');
  await sleep(500);
  console_('give build1 minecraft:stone 64');
  await sleep(500);
  const spot = await settle(bot, 'build1');
  const placed = [];
  for (let i = 0; i < 12; i++) {
    const ref = bot.blockAt(bot.entity.position.offset(i % 4 - 1, -1, 2 + Math.floor(i / 4)));
    if (!ref) continue;
    try {
      await bot.lookAt(ref.position.offset(0.5, 1, 0.5));
      const stone = bot.inventory.items().find((it) => it.name === 'stone');
      if (!stone) break;
      await bot.placeBlock(ref, { x: 0, y: 1, z: 0 });
      placed.push(ref.position.offset(0, 1, 0));
    } catch (e) { /* out of reach: skip */ }
  }
  for (const p of placed) {
    const b = bot.blockAt(p);
    if (b && b.name !== 'air') {
      try { await bot.lookAt(p.offset(0.5, 0.5, 0.5)); await bot.dig(b); } catch (e) { /* skip */ }
    }
  }
  await quit(bot);
  return { spot, placed: placed.length };
});

scenario('chat_inventory', 1, async () => {
  const bot = await connect('chat1');
  const rtts = [];
  for (let i = 0; i < 10; i++) {
    const tagText = `ping-${i}-${Date.now()}`;
    const t0 = Date.now();
    const got = new Promise((resolve) => {
      const h = (msg) => { if (msg.toString().includes(tagText)) { bot.removeListener('message', h); resolve(Date.now() - t0); } };
      bot.on('message', h);
    });
    bot.chat(tagText);
    rtts.push(await Promise.race([got, sleep(5000).then(() => null)]));
    await sleep(1000);
  }
  for (let slot = 36; slot < 45; slot++) {
    try { await bot.creative.setInventorySlot(slot, null); } catch (e) { /* ignore */ }
  }
  await quit(bot);
  return { chatRttMs: rtts.filter((x) => x !== null) };
});

// ---------- v3 attribution ----------
// v3 and v4 multiplex all connections over one tunnel, so its session lines carry
// the tunnel's cumulative wire bytes (wire_total). A scenario's traffic is the
// growth of wire_total over its window; it is booked on the window's first
// session so the per-session sums used by the summaries stay correct.
const v3Prev = { gateway: 0, origin: 0 };
function v3Attribute(role, sessions, upTo) {
  const all = parseSessions(logs[role], 0, upTo).map((x) => Number(x.wire_total ?? 0));
  const cum = all.length ? Math.max(...all) : v3Prev[role];
  const diff = cum - v3Prev[role];
  v3Prev[role] = cum;
  return sessions.map((x, i) => ({ ...x, tunnel_written: String(i === 0 ? diff : 0) }));
}

// ---------- run ----------
async function waitForSessions(role, target, timeoutMs = 30000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (parseSessions(logs[role], 0, Infinity).length >= target) return;
    await sleep(200);
  }
  throw new Error(`${role}: expected ${target} session reports, got ${parseSessions(logs[role], 0, Infinity).length}`);
}

async function main() {
  for (const p of [MC_PORT, GW_PORT, ORIGIN_PORT]) {
    if (!(await portFree(p))) throw new Error(`port ${p} is already in use; refusing to start`);
  }
  writeServerProperties();
  // Reset bench player data so every run starts from the same spawn state.
  // Only the test world (testbed/server/bench-world) is touched.
  fs.rmSync(path.join(SERVER_DIR, 'bench-world', 'playerdata'), { recursive: true, force: true });
  const cfg = writeConfigs();
  const started = Date.now();

  console.error(`[${tag}] starting paper`);
  await startPaper();
  samples.paper = [];
  console.error(`[${tag}] paper ready in ${(Date.now() - started) / 1000}s`);

  const bin = (n) => path.join(ROOT, 'bin', n);
  origin = startFCN(cfg.or, 'origin', bin('fcn-origin'));
  gw = startFCN(cfg.gw, 'gateway', bin('fcn-gateway'));
  origin.stderr.on('data', () => {});
  sample(origin.pid, 'origin');
  sample(gw.pid, 'gateway');
  sample(paper.pid, 'paper');
  // Do not probe the ports with TCP connects: a probe through the gateway is
  // logged as a real session. Wait for each process's own "listening" line.
  await waitLog('origin', 'fcn-origin listening', 10000);
  await waitLog('gateway', 'fcn-gateway listening', 10000);

  if (DUMP) {
    // Recording relay: origin -> here -> Paper. Saves the server->client stream.
    const chunks = [];
    globalThis.__dumpServer = net.createServer((c) => {
      const up = net.connect(MC_PORT, '127.0.0.1');
      c.pipe(up);
      up.on('data', (d) => { chunks.push(d); c.write(d); });
      up.on('error', () => c.destroy());
      c.on('error', () => up.destroy());
      c.on('close', () => up.destroy());
    });
    globalThis.__dumpServer.listen(TARGET_PORT, '127.0.0.1');
    globalThis.__dumpChunks = chunks;
  }

  const results = {};
  let expected = { gateway: 0, origin: 0 };
  for (const s of scenarios) {
    const winStart = Date.now();
    const info = await Promise.race([
      s.fn({}),
      sleep(150000).then(() => { throw new Error(`scenario ${s.name} timed out`); }),
    ]);
    expected = {
      gateway: expected.gateway + s.expectedSessions,
      origin: expected.origin + s.expectedSessions,
    };
    await waitForSessions('gateway', expected.gateway);
    await waitForSessions('origin', expected.origin);
    const winEnd = Date.now();
    let gatewaySessions = parseSessions(logs.gateway, winStart, winEnd);
    let originSessions = parseSessions(logs.origin, winStart, winEnd);
    if (MODE === 'v3' || MODE === 'v4') {
      gatewaySessions = v3Attribute('gateway', gatewaySessions, winEnd);
      originSessions = v3Attribute('origin', originSessions, winEnd);
    }
    if (s.name === 'warmup_chunks') { console.error(`[${tag}] warmup done`); continue; }
    results[s.name] = {
      info,
      window: { start: winStart, end: winEnd },
      gatewaySessions,
      originSessions,
    };
    console.error(`[${tag}] ${s.name} done`);
  }

  const summary = {
    tag, mode: MODE, chunking: CHUNKING, chunk: CHUNK, threshold: THRESHOLD,
    ports: { mc: MC_PORT, gateway: GW_PORT, origin: ORIGIN_PORT },
    serverVersion: VERSION,
    startedAt: new Date(started).toISOString(),
    scenarios: results,
    samples,
  };
  fs.writeFileSync(OUT, JSON.stringify(summary, null, 2));
  if (DUMP && globalThis.__dumpChunks) fs.writeFileSync(DUMP, Buffer.concat(globalThis.__dumpChunks));
  fs.writeFileSync(path.join(RUN_DIR, tag, 'gateway.log'), logs.gateway.map((e) => `${e.t} ${e.line}`).join('\n'));
  fs.writeFileSync(path.join(RUN_DIR, tag, 'origin.log'), logs.origin.map((e) => `${e.t} ${e.line}`).join('\n'));
  console.error(`[${tag}] wrote ${OUT}`);
}

let shuttingDown = false;
async function shutdown(code) {
  if (shuttingDown) return;
  shuttingDown = true;
  for (const t of timers) clearInterval(t);
  globalThis.__dumpServer?.close();
  await stopAll();
  console.error(`[${tag}] stopped ${children.length} owned processes`);
  process.exit(code ?? process.exitCode ?? 0);
}

// Stop everything this script started as soon as free space drops below 10 GiB.
timers.push(disk.watch(ROOT, (msg) => {
  console.error(`[${tag}] STOPPING: ${msg}`);
  shutdown(75);
}));

main()
  .catch((e) => { console.error(`[${tag}] FAILED: ${e.stack || e}`); process.exitCode = 1; })
  .finally(() => shutdown());
