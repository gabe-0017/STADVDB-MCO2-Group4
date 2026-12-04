/**
 * Local reads and writes on this node's copy of the data.
 * A write and its outbox entries are saved in ONE local transaction, so a write
 * can never be committed without a record of where it still has to be copied.
 */
const { randomUUID } = require('crypto');
const { pool, withTransaction, sleep } = require('./db');
const { NODE_ID, NEW_ID_BASE } = require('./config');
const { storesRow, fragmentOf, replicationTargets } = require('./partition');

const COLS = ['trans_id', 'account_id', 'trans_date', 'type', 'amount', 'balance'];
const EDITABLE = ['trans_date', 'type', 'amount', 'balance']; // account_id is the partition key, so it can't change
const TYPES = ['Credit', 'Debit (Withdrawal)'];

class AppError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

function cleanRow(input, { partial = false } = {}) {
  const out = {};
  const fields = partial ? EDITABLE : COLS.filter((c) => c !== 'trans_id');
  for (const f of fields) {
    if (input[f] === undefined || input[f] === '') {
      if (!partial) throw new AppError(400, `Missing field: ${f}`);
      continue;
    }
    out[f] = input[f];
  }
  if ('account_id' in out) {
    out.account_id = Number(out.account_id);
    if (!Number.isInteger(out.account_id) || out.account_id <= 0) throw new AppError(400, 'account_id must be a positive whole number');
  }
  for (const f of ['amount', 'balance']) {
    if (f in out) {
      out[f] = Number(out[f]);
      if (!Number.isFinite(out[f])) throw new AppError(400, `${f} must be a number`);
      out[f] = Math.round(out[f] * 100) / 100;
    }
  }
  if ('type' in out && !TYPES.includes(out.type)) throw new AppError(400, `type must be one of: ${TYPES.join(', ')}`);
  if ('trans_date' in out) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(out.trans_date) || Number.isNaN(Date.parse(out.trans_date))) {
      throw new AppError(400, 'trans_date must be YYYY-MM-DD');
    }
  }
  if (partial && Object.keys(out).length === 0) throw new AppError(400, `Nothing to update. Editable fields: ${EDITABLE.join(', ')}`);
  return out;
}

async function lockCurrent(conn, transId) {
  const [[row]] = await conn.query('SELECT * FROM trans WHERE trans_id = ? FOR UPDATE', [transId]);
  const [[ver]] = await conn.query('SELECT version, origin_node, deleted FROM trans_version WHERE trans_id = ? FOR UPDATE', [transId]);
  return { row: row || null, ver: ver || null };
}

// New ids end in this node's number, so two nodes never make the same id.
// The counter lives in memory (one app process per node, so no two inserts get the same id) and
// restarts from the highest id already used, found in trans or trans_version (deleted rows keep a tombstone there).
let lastNewId = null;
async function nextNewId() {
  if (lastNewId === null) {
    const [[r]] = await pool.query(
      `SELECT GREATEST(
         COALESCE((SELECT MAX(trans_id) FROM trans WHERE trans_id >= ? AND trans_id % 10 = ?), 0),
         COALESCE((SELECT MAX(trans_id) FROM trans_version WHERE trans_id >= ? AND trans_id % 10 = ?), 0)) AS m`,
      [NEW_ID_BASE, NODE_ID, NEW_ID_BASE, NODE_ID],
    );
    if (lastNewId === null) lastNewId = Number(r.m) || NEW_ID_BASE - 10 + NODE_ID;
  }
  lastNewId += 10;
  return lastNewId;
}

const RETRYABLE = new Set(['ER_LOCK_DEADLOCK', 'ER_DUP_ENTRY']);

/**
 * Write locally, record outbox entries, commit.
 *   op: 'INSERT' | 'UPDATE' | 'DELETE'
 *   holdMs: keep the transaction open (uncommitted) this long before committing (for the concurrency demos)
 */
async function writeLocal({ op, transId, data, isolation, holdMs = 0 }) {
  const autoId = op === 'INSERT' && !transId;
  let attempt = 0;
  for (;;) {
    attempt += 1;
    const started = Date.now();
    try {
      const result = await withTransaction(isolation, async (conn) => {
        let id = transId ? Number(transId) : null;
        if (autoId) id = await nextNewId();
        if (!Number.isInteger(id) || id <= 0) throw new AppError(400, 'trans_id must be a positive whole number');

        const { row: cur, ver } = await lockCurrent(conn, id);
        let after = null;
        if (op === 'INSERT') {
          if (cur) throw new AppError(409, `trans_id ${id} already exists`);
          after = { trans_id: id, ...cleanRow(data) };
          if (!storesRow(after.account_id)) {
            const owner = fragmentOf(after.account_id);
            throw new AppError(400, `Account ${after.account_id} is ${owner === 2 ? 'even' : 'odd'}, so it belongs to Node ${owner}; insert it on Node 1 or Node ${owner}`);
          }
          await conn.query('INSERT INTO trans (trans_id, account_id, trans_date, type, amount, balance) VALUES (?,?,?,?,?,?)',
            COLS.map((c) => after[c]));
        } else {
          if (!cur) throw new AppError(404, `trans_id ${id} not found on Node ${NODE_ID}`);
          if (op === 'UPDATE') {
            const changes = cleanRow(data || {}, { partial: true });
            after = { ...cur, ...changes };
            const sets = Object.keys(changes).map((c) => `${c} = ?`).join(', ');
            await conn.query(`UPDATE trans SET ${sets} WHERE trans_id = ?`, [...Object.values(changes), id]);
          } else {
            await conn.query('DELETE FROM trans WHERE trans_id = ?', [id]);
          }
        }

        const accountId = (after || cur).account_id;
        const version = Math.max(Date.now(), (ver ? Number(ver.version) : 0) + 1);
        await conn.query(
          `INSERT INTO trans_version (trans_id, version, origin_node, deleted) VALUES (?,?,?,?)
           ON DUPLICATE KEY UPDATE version = VALUES(version), origin_node = VALUES(origin_node), deleted = VALUES(deleted)`,
          [id, version, NODE_ID, op === 'DELETE' ? 1 : 0],
        );

        const txnId = randomUUID();
        const targets = replicationTargets(accountId);
        for (const t of targets) {
          await conn.query(
            'INSERT INTO replication_log (txn_id, target_node, op, trans_id, payload, version) VALUES (?,?,?,?,?,?)',
            [txnId, t, op, id, after ? JSON.stringify(after) : null, version],
          );
        }

        if (holdMs > 0) await sleep(Math.min(Number(holdMs), 30000)); // still uncommitted here

        return { txnId, op, trans_id: id, before: cur, after, version, targets };
      });
      return { ...result, attempts: attempt, localMs: Date.now() - started, committedAt: Date.now() };
    } catch (err) {
      if (RETRYABLE.has(err.code) && attempt < 5 && !(err.code === 'ER_DUP_ENTRY' && !autoId)) {
        await sleep(20 * attempt);
        continue;
      }
      if (err.code === 'ER_DUP_ENTRY') throw new AppError(409, `trans_id ${transId} already exists`);
      throw err;
    }
  }
}

/**
 * Read one row inside a transaction. With readDelayMs > 0 it reads the row a second
 * time after the delay, in the same transaction, to show (non-)repeatable reads.
 */
async function readRow(transId, { isolation, readDelayMs = 0 } = {}) {
  const started = Date.now();
  return withTransaction(isolation, async (conn) => {
    const q = 'SELECT * FROM trans WHERE trans_id = ?';
    const [[first]] = await conn.query(q, [transId]);
    const firstReadAt = Date.now();
    const firstMs = firstReadAt - started;
    let second;
    if (readDelayMs > 0) {
      await sleep(Math.min(Number(readDelayMs), 30000));
      [[second]] = await conn.query(q, [transId]);
    }
    const [[ver]] = await conn.query('SELECT version, origin_node, deleted FROM trans_version WHERE trans_id = ?', [transId]);
    return {
      row: first || null,
      ...(readDelayMs > 0 ? { secondRead: second || null, changedBetweenReads: JSON.stringify(first) !== JSON.stringify(second) } : {}),
      version: ver || null,
      firstReadMs: firstMs,
      firstReadAt,
      totalMs: Date.now() - started,
    };
  });
}

async function listRows({ account_id, year, type, trans_id, page = 1, limit = 25, isolation } = {}) {
  const where = [];
  const params = [];
  if (trans_id) { where.push('trans_id = ?'); params.push(Number(trans_id)); }
  if (account_id) { where.push('account_id = ?'); params.push(Number(account_id)); }
  if (year) { where.push('trans_date >= ? AND trans_date < ?'); params.push(`${Number(year)}-01-01`, `${Number(year) + 1}-01-01`); }
  if (type) { where.push('type = ?'); params.push(type); }
  const lim = Math.min(Math.max(Number(limit) || 25, 1), 200);
  const off = (Math.max(Number(page) || 1, 1) - 1) * lim;
  const w = where.length ? `WHERE ${where.join(' AND ')}` : '';
  return withTransaction(isolation, async (conn) => {
    const [rows] = await conn.query(`SELECT * FROM trans ${w} ORDER BY trans_id DESC LIMIT ? OFFSET ?`, [...params, lim, off]);
    return { rows, page: Number(page) || 1, limit: lim };
  });
}

async function fragmentChecksum(range) {
  const [[r]] = await pool.query(
    `SELECT COUNT(*) AS row_count,
            COALESCE(SUM(CRC32(CONCAT_WS('|', trans_id, account_id, trans_date, type, amount, balance))), 0) AS checksum
     FROM trans WHERE ${range.where}`, range.params,
  );
  return { row_count: Number(r.row_count), checksum: String(r.checksum) };
}

module.exports = { writeLocal, readRow, listRows, fragmentChecksum, AppError, TYPES, EDITABLE };
