// SAM extract → sharded lookup files (Phase 2a).
//
// Streams the big SAM Public extract and writes ~1,000 tiny JSON shards keyed by the
// first 2 chars of the UEI. Each shard maps UEI → the compact SAM fields the app fills.
// The lookup button fetches ONE shard (~70 KB) and reads the company's record — so
// per-company lookups need no SAM API call and have no rate limit.
//
// Run:  node scripts/sam-extract/shard.mjs
// Reads the newest out/*.dat, writes out/shards/<PREFIX>.json.

import { createReadStream, mkdirSync, readdirSync, statSync, writeFileSync, rmSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { F } from './download.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const OUT = join(HERE, 'out');
// Where the shard files are written. Default is out/shards; set SAM_SHARD_OUT to a
// OneDrive-synced SAM Cache folder so the refresh uploads itself (no drag-drop).
const SHARDS = process.env.SAM_SHARD_OUT || join(OUT, 'shards');
const MIN_ENTITIES = 500_000; // the 2026-07 extract held 893,254

const g = (f, pos) => (f[pos - 1] ?? '').trim();
const ymd = (s) => (/^\d{8}$/.test(s) ? `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}` : '');
const tilde = (s) => (s ? s.split('~').filter(Boolean) : []);
const naics = (s) => tilde(s).map((x) => x.replace(/[A-Za-z]+$/, ''));

// Compact record: only the SAM-only fields the app needs (short keys to keep shards small).
function compact(rec) {
  const f = rec.split('|');
  const uei = g(f, F.uei);
  if (!uei) return null;
  const r = { c: g(f, F.cage), pn: g(f, F.primaryNaics) };
  const n = naics(g(f, F.naicsList)); if (n.length) r.n = n;
  const p = tilde(g(f, F.pscList)); if (p.length) r.p = p;
  const b = tilde(g(f, F.businessTypes)); if (b.length) r.b = b;
  const s = g(f, F.status); if (s) r.s = s;
  const e = ymd(g(f, F.expiration)); if (e) r.e = e;
  // name + address come from USAspending at lookup time, so they're not stored here.
  return { uei, r };
}

async function main() {
  const dat = readdirSync(OUT).filter((x) => x.endsWith('.dat')).map((x) => ({ x, size: statSync(join(OUT, x)).size })).sort((a, b) => b.size - a.size)[0];
  if (!dat) { console.error('No out/*.dat file — run download.mjs first.'); process.exit(1); }
  console.log(`Sharding ${dat.x} (${(dat.size / 1e6).toFixed(1)} MB)…`);

  const buckets = new Map(); // prefix -> { UEI: compact }
  let total = 0; let first = true; let tail = '';
  let badUei = 0; let withCage = 0; let badCage = 0;

  await new Promise((resolve, reject) => {
    const s = createReadStream(join(OUT, dat.x), { encoding: 'latin1', highWaterMark: 1 << 20 });
    const handle = (raw, isFirst) => {
      let rec = raw.replace(/^\s+/, '');
      if (isFirst && rec.startsWith('BOF')) { const nl = rec.indexOf('\n'); if (nl >= 0) rec = rec.slice(nl + 1).replace(/^\s+/, ''); }
      if (!rec || rec.startsWith('EOF')) return;
      const c = compact(rec);
      if (!c) return;
      const key = c.uei.slice(0, 2).toUpperCase();
      let m = buckets.get(key); if (!m) { m = {}; buckets.set(key, m); }
      m[c.uei] = c.r; total++;
      if (!/^[A-Z0-9]{12}$/.test(c.uei)) badUei++;
      if (c.r.c) { withCage++; if (!/^[A-Z0-9]{5}$/.test(c.r.c)) badCage++; }
    };
    s.on('data', (chunk) => {
      const buf = tail + chunk;
      const parts = buf.split('!end');
      tail = parts.pop(); // incomplete trailing record
      for (const part of parts) { handle(part, first); first = false; }
    });
    s.on('end', () => { if (tail.trim()) handle(tail, first); resolve(); });
    s.on('error', reject);
  });

  // The publish step force-pushes the data branch, so shards from a file that didn't parse
  // as SAM Public V2 would replace the last good month. Stop before writing any.
  const problems = [];
  if (total < MIN_ENTITIES) problems.push(`only ${total.toLocaleString()} entities (expected ~890K, minimum ${MIN_ENTITIES.toLocaleString()})`);
  if (badUei > total * 0.01) problems.push(`${badUei.toLocaleString()} values in field ${F.uei} are not 12-character UEIs`);
  if (badCage > withCage * 0.05) problems.push(`${badCage.toLocaleString()} of ${withCage.toLocaleString()} values in field ${F.cage} are not 5-character CAGE codes`);
  if (problems.length) {
    console.error('Extract does not look like SAM Public V2; not writing shards:');
    for (const p of problems) console.error(`  - ${p}`);
    process.exit(1);
  }

  rmSync(SHARDS, { recursive: true, force: true });
  mkdirSync(SHARDS, { recursive: true });
  let bytes = 0;
  for (const [key, obj] of buckets) {
    const json = JSON.stringify(obj);
    writeFileSync(join(SHARDS, `${key}.json`), json);
    bytes += json.length;
  }
  const sizes = [...buckets.values()].map((o) => JSON.stringify(o).length);
  const avg = sizes.reduce((a, b) => a + b, 0) / sizes.length;
  console.log(`\nDone.`);
  console.log(`  entities sharded: ${total.toLocaleString()}`);
  console.log(`  shard files:      ${buckets.size}`);
  console.log(`  total shard size: ${(bytes / 1e6).toFixed(1)} MB  (avg ${(avg / 1024).toFixed(0)} KB/shard, max ${(Math.max(...sizes) / 1024).toFixed(0)} KB)`);
  console.log(`  output:           scripts/sam-extract/out/shards/`);
}

main().catch((e) => { console.error(String((e && e.stack) || e)); process.exit(1); });
