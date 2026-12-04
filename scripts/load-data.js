/**
 * Loads the trans CSV into THIS node's database, keeping only the rows this node stores:
 *   Node 1 -> every row, Node 2 -> even account_id, Node 3 -> odd account_id
 *
 * Usage:  node scripts/load-data.js data/trans.csv.gz      (plain .csv works too)
 * CSV columns (header row required): trans_id, account_id, newdate (or trans_date), type, amount, balance
 * Empties trans and the replication tables first, so it is safe to run again.
 */
require('dotenv').config();
const fs = require('fs');
const zlib = require('zlib');
const readline = require('readline');
const { pool } = require('../src/db');
const { NODE_ID } = require('../src/config');
const { storesRow } = require('../src/partition');

const TYPE_MAP = { VYBER: 'Debit (Withdrawal)', PRIJEM: 'Credit', VYDAJ: 'Debit' };

function splitCsv(line) {
  const out = [];
  let cur = '';
  let q = false;
  for (let i = 0; i < line.length; i += 1) {
    const c = line[i];
    if (q) {
      if (c === '"' && line[i + 1] === '"') { cur += '"'; i += 1; } else if (c === '"') q = false; else cur += c;
    } else if (c === '"') q = true;
    else if (c === ',') { out.push(cur); cur = ''; } else cur += c;
  }
  out.push(cur);
  return out;
}

async function main() {
  const file = process.argv[2];
  if (!file) { console.error('Usage: node scripts/load-data.js <trans.csv[.gz]>'); process.exit(1); }
  if (!fs.existsSync(file)) { console.error(`File not found: ${file}`); process.exit(1); }
  for (const t of ['applied_log', 'replication_log', 'trans_version', 'trans']) await pool.query(`TRUNCATE TABLE ${t}`);

  // open the file only after the awaits above, or readline can lose lines while nobody is listening
  let input = fs.createReadStream(file);
  if (file.endsWith('.gz')) input = input.pipe(zlib.createGunzip());
  const rl = readline.createInterface({ input, crlfDelay: Infinity });

  let header = null;
  let batch = [];
  let kept = 0;
  let seen = 0;
  const flush = async () => {
    if (!batch.length) return;
    await pool.query('INSERT INTO trans (trans_id, account_id, trans_date, type, amount, balance) VALUES ?', [batch]);
    kept += batch.length;
    batch = [];
  };

  for await (const raw of rl) {
    const line = raw.trim();
    if (!line) continue;
    const cells = splitCsv(line);
    if (!header) {
      header = cells.map((h) => h.trim().toLowerCase());
      continue;
    }
    const r = Object.fromEntries(header.map((h, i) => [h, cells[i]]));
    const date = (r.trans_date || r.newdate || r.date || '').slice(0, 10);
    seen += 1;
    if (!storesRow(r.account_id)) continue;
    const type = TYPE_MAP[r.type] || r.type;
    batch.push([Number(r.trans_id), Number(r.account_id), date, type, Number(r.amount), Number(r.balance)]);
    if (batch.length >= 5000) {
      await flush();
      if (kept % 100000 === 0) console.log(`  ${kept} rows loaded...`);
    }
  }
  await flush();
  console.log(`Node ${NODE_ID}: read ${seen} rows, loaded ${kept}.`);
  await pool.end();
}

main().catch((e) => { console.error(e); process.exit(1); });
