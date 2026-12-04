// Ideal (unbounded, no idle flush) chunk-cache hit rate on a captured stream.
import fs from 'node:fs';
import crypto from 'node:crypto';
const buf = fs.readFileSync(process.argv[2]);
// splitmix64 gear table, same as internal/fcn/chunker.go
const gear = new BigUint64Array(256);
{ let x = 0x9E3779B97F4A7C15n; const M = (1n << 64n) - 1n;
  for (let i = 0; i < 256; i++) { x = (x + 0x9E3779B97F4A7C15n) & M; let z = x;
    z = ((z ^ (z >> 30n)) * 0xBF58476D1CE4E5B9n) & M; z = ((z ^ (z >> 27n)) * 0x94D049BB133111EBn) & M;
    gear[i] = z ^ (z >> 31n); } }
function chunksFixed(size) { const out = []; for (let o = 0; o < buf.length; o += size) out.push([o, Math.min(size, buf.length - o)]); return out; }
function chunksCDC(avg) {
  const min = avg / 4, max = avg * 4, mask = BigInt(avg - 1), M = (1n << 64n) - 1n;
  const out = []; let start = 0, h = 0n;
  for (let i = 0; i < buf.length; i++) {
    h = ((h << 1n) + gear[buf[i]]) & M;
    const n = i - start + 1;
    if (n < min) continue;
    if (n >= max || (h & mask) === 0n) { out.push([start, n]); start = i + 1; h = 0n; }
  }
  if (start < buf.length) out.push([start, buf.length - start]);
  return out;
}
function ideal(name, chunks) {
  const seen = new Set(); let hitBytes = 0, hits = 0;
  for (const [o, n] of chunks) {
    const k = crypto.createHash('sha256').update(buf.subarray(o, o + n)).digest('hex');
    if (seen.has(k)) { hitBytes += n; hits++; } else seen.add(k);
  }
  const avg = Math.round(buf.length / chunks.length);
  console.log(`${name.padEnd(14)} chunks=${String(chunks.length).padStart(6)} avg=${String(avg).padStart(6)}B  chunk-hit=${(100*hits/chunks.length).toFixed(1).padStart(5)}%  byte-hit=${(100*hitBytes/buf.length).toFixed(1).padStart(5)}%`);
}
console.log(`stream ${buf.length} bytes`);
ideal('fixed 16K', chunksFixed(16384));
ideal('fixed 2K', chunksFixed(2048));
ideal('cdc 16K', chunksCDC(16384));
ideal('cdc 2K', chunksCDC(2048));
