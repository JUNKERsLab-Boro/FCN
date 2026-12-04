// Fraction of server->client bytes that repeat an earlier W-byte window
// (any alignment). Upper bound on what a chunk cache could ever match.
import fs from 'node:fs';
const buf = fs.readFileSync(process.argv[2]);
for (const W of [64, 512, 2048]) {
  const seen = new Set();
  const dupMark = new Uint8Array(buf.length);
  const step = 1;
  let h = 0n; const B = 1000003n; const M = (1n << 61n) - 1n;
  // rolling polynomial hash over windows of length W
  let pow = 1n; for (let i = 0; i < W; i++) pow = (pow * B) % M;
  let cur = 0n;
  for (let i = 0; i < buf.length; i++) {
    cur = (cur * B + BigInt(buf[i])) % M;
    if (i >= W) cur = (cur - (BigInt(buf[i - W]) * pow) % M + M) % M;
    if (i >= W - 1) {
      const key = cur.toString(36);
      const start = i - W + 1;
      if (seen.has(key)) { for (let k = start; k <= i; k++) dupMark[k] = 1; }
      else seen.add(key);
    }
  }
  let dup = 0; for (const v of dupMark) dup += v;
  console.log(`window ${W}B: ${(100 * dup / buf.length).toFixed(1)}% of ${buf.length} bytes lie in a repeated window`);
}
