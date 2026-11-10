// SAM.gov Public Entity Extract — downloader + inspector (Phase 1).
//
// The PUBLIC monthly extract is ONE request (personal key, NO IP allowlist) that
// returns the entire public registry — UEI, CAGE, NAICS, PSC, business types,
// registration status. We download it monthly and match our companies locally,
// instead of per-company API calls (10/day). See README.md.
//
// This script downloads + inspects the file and prints a LABELED preview of the
// fields we'll extract, so we can confirm the layout before writing the parser.
// It re-uses an already-downloaded file (so re-running is FREE — no API request).
//
// Run (PowerShell):  $env:SAM_API_KEY="your_key"; node scripts/sam-extract/download.mjs
// Run (bash):        SAM_API_KEY=your_key node scripts/sam-extract/download.mjs
// Options:  SAM_EXTRACT_DATE=07/2026 (pick a month) · SAM_FORCE=1 (re-download)

import { mkdirSync, createWriteStream, createReadStream, readdirSync, statSync, openSync, readSync, closeSync, renameSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { join, dirname, basename, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const OUT = join(HERE, 'out');
mkdirSync(OUT, { recursive: true });

// Field positions (1-indexed) in the pipe-delimited SAM Public V2 record. Verified
// against a real 2026-07 record; Phase 2's parser imports these same positions.
export const F = {
  uei: 1, cage: 4, status: 6, purpose: 7, initialReg: 8, expiration: 9, lastUpdate: 10,
  legalName: 12, addr1: 16, addr2: 17, city: 18, state: 19, zip: 20, zip4: 21, country: 22,
  businessTypes: 32, primaryNaics: 33, naicsList: 35, pscList: 37,
};

export const ymd = (s) => (/^\d{8}$/.test(s) ? `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}` : s || '');
export const tilde = (s) => (s ? s.split('~').filter(Boolean) : []);
export const naicsCodes = (s) => tilde(s).map((x) => x.replace(/[A-Za-z]+$/, '')); // strip trailing Y/N flag
export const cleanRecord = (raw, i) => {
  let r = raw.replace(/^\s+/, '');
  if (i === 0 && r.startsWith('BOF')) { const nl = r.indexOf('\n'); if (nl >= 0) r = r.slice(nl + 1).replace(/^\s+/, ''); }
  return r;
};
const get = (fields, pos) => (fields[pos - 1] ?? '').trim();

export function mapRecord(rec) {
  const f = rec.split('|');
  return {
    uei: get(f, F.uei), cage: get(f, F.cage),
    status: get(f, F.status), expiration: ymd(get(f, F.expiration)),
    legalName: get(f, F.legalName),
    address: [get(f, F.addr1), get(f, F.addr2), [get(f, F.city), get(f, F.state)].filter(Boolean).join(', '), get(f, F.zip)].filter(Boolean).join(', '),
    primaryNaics: get(f, F.primaryNaics),
    naics: naicsCodes(get(f, F.naicsList)),
    psc: tilde(get(f, F.pscList)),
    businessTypes: tilde(get(f, F.businessTypes)),
    fieldCount: f.length,
  };
}

async function main() {
  const KEY = process.env.SAM_API_KEY;
  const existing = readdirSync(OUT).filter((x) => x.endsWith('.dat')).map((x) => ({ x, size: statSync(join(OUT, x)).size })).sort((a, b) => b.size - a.size)[0];

  if (existing && process.env.SAM_FORCE !== '1') {
    console.log(`Using already-downloaded ${existing.x} (${(existing.size / 1e6).toFixed(1)} MB) — no API request. SAM_FORCE=1 to re-download.`);
    inspect(join(OUT, existing.x));
    return;
  }
  if (!KEY) { console.error('Missing SAM_API_KEY (and no downloaded file to inspect).'); process.exit(1); }

  const now = new Date();
  const date = process.env.SAM_EXTRACT_DATE || `${String(now.getMonth() + 1).padStart(2, '0')}/${now.getFullYear()}`;
  const url = `https://api.sam.gov/data-services/v1/extracts?api_key=${encodeURIComponent(KEY)}&fileType=ENTITY&sensitivity=PUBLIC&frequency=MONTHLY&date=${encodeURIComponent(date)}`;
  const redact = (s) => String(s).replace(new RegExp(KEY, 'g'), '***KEY***');

  console.log(`Requesting PUBLIC MONTHLY entity extract for ${date}…`);
  let res = await fetch(url, { headers: { 'X-Api-Key': KEY, Accept: 'application/zip' } });
  console.log(`  HTTP ${res.status} ${res.statusText} · content-type: ${res.headers.get('content-type')}`);
  if (res.status === 429) { console.error('Rate limited (429) — wait and retry; one download = one request.'); process.exit(1); }
  if (!res.ok) { console.error('Failed:', redact(await res.text().catch(() => '')).slice(0, 800)); process.exit(1); }
  if ((res.headers.get('content-type') || '').includes('application/json')) {
    const meta = await res.json();
    const link = findLink(meta);
    if (!link) { console.error('No download link in metadata:', redact(JSON.stringify(meta)).slice(0, 600)); process.exit(1); }
    res = await fetch(link, { headers: { 'X-Api-Key': KEY, Accept: 'application/zip' } });
    if (!res.ok) { console.error('Link download failed:', res.status); process.exit(1); }
  }

  const zipPath = join(OUT, `sam_public_${date.replace('/', '-')}.zip`);
  await saveStream(res, zipPath);
  console.log(`  Saved ${zipPath} (${(statSync(zipPath).size / 1e6).toFixed(1)} MB); unzipping…`);
  const dat = extractDataFile(zipPath);
  if (!dat) process.exit(1);
  inspect(dat);
}

// Unzips the extract and returns its data file, moved to out/<name>.dat where shard.mjs
// looks. The data file is the largest non-zip file, wherever it lands: a subfolder, any
// extension or letter case, or one nested zip down. The zip listing is always printed so
// a changed layout shows up in the Actions log.
const MIN_DATA_BYTES = 50e6; // the public extract unzips to ~550 MB

export function extractDataFile(zipPath) {
  console.log('  Zip contents:');
  listZip(zipPath);
  unzip(zipPath, OUT);
  let data = largestFile(OUT);
  if (!data || data.size < MIN_DATA_BYTES) {
    for (const inner of walk(OUT).filter((f) => /\.zip$/i.test(f.path) && resolve(f.path) !== resolve(zipPath))) {
      console.log(`  Nested zip ${inner.path}; unzipping…`);
      listZip(inner.path);
      unzip(inner.path, dirname(inner.path));
    }
    data = largestFile(OUT);
  }
  if (!data || data.size < MIN_DATA_BYTES) {
    console.error(`No data file (non-zip, ≥ ${MIN_DATA_BYTES / 1e6} MB) in the extract. Files after unzip:`);
    for (const f of walk(OUT)) console.error(`  ${f.path} (${(f.size / 1e6).toFixed(1)} MB)`);
    return null;
  }
  const target = join(OUT, basename(data.path).replace(/\.[^.]*$/, '') + '.dat');
  if (resolve(data.path) !== resolve(target)) {
    renameSync(data.path, target);
    console.log(`  Data file ${data.path} → ${target}`);
  }
  return target;
}

// Cross-platform: unzip (Linux/mac/CI) → tar (Windows 10+ bsdtar handles .zip) → PowerShell.
// unzip exits 1 for warnings with the files still extracted, so 1 counts as success.
function run(cmd, args, okCodes = [0]) {
  const r = spawnSync(cmd, args, { encoding: 'utf8', maxBuffer: 1 << 26 });
  return !r.error && okCodes.includes(r.status) ? r.stdout || '' : null;
}
function unzip(zip, dest) {
  if (run('unzip', ['-o', '-qq', zip, '-d', dest], [0, 1]) !== null) return;
  if (run('tar', ['-xf', zip, '-C', dest]) !== null) return;
  if (run('powershell', ['-NoProfile', '-Command', `Expand-Archive -LiteralPath '${zip}' -DestinationPath '${dest}' -Force`]) !== null) return;
  throw new Error(`Could not unzip ${zip}`);
}
function listZip(zip) {
  const out = run('unzip', ['-l', zip]) ?? run('tar', ['-tvf', zip]);
  if (out) console.log(out.trimEnd().split('\n').slice(0, 30).map((l) => `    ${l}`).join('\n'));
}
function walk(dir) {
  return readdirSync(dir, { withFileTypes: true }).flatMap((e) => {
    const p = join(dir, e.name);
    if (e.isDirectory()) return walk(p);
    return e.isFile() ? [{ path: p, size: statSync(p).size }] : [];
  });
}
function largestFile(dir) {
  return walk(dir).filter((f) => !/\.zip$/i.test(f.path)).sort((a, b) => b.size - a.size)[0];
}

function inspect(path) {
  const name = path.split(/[\\/]/).pop();
  const size = statSync(path).size;
  const head = readHead(path, 20000);
  const records = head.split('!end').map(cleanRecord).filter((r) => r && !r.startsWith('EOF'));

  console.log('');
  console.log('==================== MAPPED PREVIEW (confirm this looks right) ====================');
  console.log(`file: ${name}  (${(size / 1e6).toFixed(1)} MB)`);
  records.slice(0, 3).forEach((rec, i) => {
    const m = mapRecord(rec);
    console.log(`\n— record ${i + 1} (${m.fieldCount} fields) —`);
    console.log(`  UEI:            ${m.uei}`);
    console.log(`  CAGE:           ${m.cage}`);
    console.log(`  Legal name:     ${m.legalName}`);
    console.log(`  Reg status:     ${m.status}   Expiration: ${m.expiration}`);
    console.log(`  Address:        ${m.address}`);
    console.log(`  Primary NAICS:  ${m.primaryNaics}`);
    console.log(`  NAICS (${String(m.naics.length).padStart(2)}):     ${m.naics.slice(0, 12).join(', ')}${m.naics.length > 12 ? ' …' : ''}`);
    console.log(`  PSC (${String(m.psc.length).padStart(2)}):       ${m.psc.join(', ')}`);
    console.log(`  Biz types:      ${m.businessTypes.join(', ')}`);
  });
  console.log('\nStreaming full-file record count…');
  countRecords(path).then((n) => {
    console.log(`total entities in extract: ~${n.toLocaleString()}`);
    console.log('==================================================================================');
    console.log('If the labels line up with the values, Phase 2 parser is good to build.');
  });
}

async function countRecords(path) {
  return new Promise((resolve, reject) => {
    let count = 0; let tail = '';
    const s = createReadStream(path, { encoding: 'latin1', highWaterMark: 1 << 20 });
    s.on('data', (chunk) => {
      const buf = tail + chunk;
      let idx = 0; let from = 0;
      while ((idx = buf.indexOf('!end', from)) !== -1) { count++; from = idx + 4; }
      tail = buf.slice(Math.max(0, buf.length - 4));
    });
    s.on('end', () => resolve(count));
    s.on('error', reject);
  });
}

function findLink(o) {
  let found = null;
  const walk = (x) => {
    if (found || x == null) return;
    if (typeof x === 'string' && /^https?:\/\/.*(extract|\.zip)/i.test(x)) { found = x; return; }
    if (Array.isArray(x)) x.forEach(walk); else if (typeof x === 'object') Object.values(x).forEach(walk);
  };
  walk(o); return found;
}
async function saveStream(res, path) {
  const out = createWriteStream(path); const reader = res.body.getReader();
  for (;;) { const { done, value } = await reader.read(); if (done) break; out.write(Buffer.from(value)); }
  await new Promise((r) => out.end(r));
}
function readHead(path, bytes) {
  const fd = openSync(path, 'r'); const buf = Buffer.alloc(bytes);
  const n = readSync(fd, buf, 0, bytes, 0); closeSync(fd);
  return buf.subarray(0, n).toString('latin1');
}

// Only run when executed directly, so Phase 2 can `import { F, mapRecord } from './download.mjs'`.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((e) => { console.error(String((e && e.stack) || e)); process.exit(1); });
}
