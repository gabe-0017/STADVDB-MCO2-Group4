/**
 * Replication and recovery.
 *
 * Sending side (outbox):  drain(target) sends this node's PENDING replication_log entries for one
 *   target, oldest first. It stops at the first failure so later writes never overtake earlier ones.
 *   A background timer calls drain() every RETRY_INTERVAL_MS, so failed copies are retried until they land.
 *
 * Receiving side (inbox): applyRemote(entry) applies a copied write using last-writer-wins on
 *   (version, origin_node) and records the txn_id in applied_log, so receiving the same write twice
 *   (e.g. after a retry whose first reply got lost) changes nothing.
 *
 * Recovery: when a node comes back online it asks the nodes that send to it to drain their queues to it now.
 */
const { pool, withTransaction } = require('./db');
const { NODE_ID, PEERS, REPL_TIMEOUT_MS, RETRY_INTERVAL_MS } = require('./config');
const { storesRow } = require('./partition');
const state = require('./state');

const draining = {}; // target -> promise (one drain per target at a time)

async function post(nodeId, path, body, timeoutMs = REPL_TIMEOUT_MS) {
  const base = PEERS[nodeId];
  if (!base) throw new Error(`No address configured for Node ${nodeId}`);
  const res = await fetch(base + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {}),
    signal: AbortSignal.timeout(timeoutMs),
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(json.error || `HTTP ${res.status}`);
  return json;
}

async function get(nodeId, path, timeoutMs = REPL_TIMEOUT_MS) {
  const res = await fetch(PEERS[nodeId] + path, { signal: AbortSignal.timeout(timeoutMs) });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(json.error || `HTTP ${res.status}`);
  return json;
}

function errText(err) {
  if (err.name === 'TimeoutError') return 'timed out';
  return (err.cause && err.cause.code) || err.message;
}

async function drainOnce(target) {
  let sent = 0;
  for (;;) {
    if (!state.isOnline()) return { target, sent, stoppedBecause: 'this node is offline' };
    const [entries] = await pool.query(
      "SELECT * FROM replication_log WHERE target_node = ? AND status = 'PENDING' ORDER BY log_id LIMIT 100", [target],
    );
    if (entries.length === 0) return { target, sent, pending: 0 };
    for (const e of entries) {
      try {
        const reply = await post(target, '/api/replicate', {
          txn_id: e.txn_id, origin_node: NODE_ID, op: e.op, trans_id: e.trans_id,
          payload: typeof e.payload === 'string' ? JSON.parse(e.payload) : e.payload, version: Number(e.version),
        });
        await pool.query(
          "UPDATE replication_log SET status = 'DONE', attempts = attempts + 1, last_error = NULL, done_at = CURRENT_TIMESTAMP(3) WHERE log_id = ?",
          [e.log_id],
        );
        sent += 1;
        if (reply.result === 'SKIPPED_OLDER') {
          state.log('conflict', `Node ${target} kept its newer value of trans ${e.trans_id}; our write ${e.txn_id.slice(0, 8)} lost (last-writer-wins)`);
        }
      } catch (err) {
        const msg = errText(err).slice(0, 250);
        await pool.query('UPDATE replication_log SET attempts = attempts + 1, last_error = ? WHERE log_id = ?', [msg, e.log_id]);
        const [[p]] = await pool.query("SELECT COUNT(*) AS n FROM replication_log WHERE target_node = ? AND status = 'PENDING'", [target]);
        if (e.attempts === 0) state.log('replication-failed', `Could not copy ${e.op} of trans ${e.trans_id} to Node ${target} (${msg}); kept in queue for retry`);
        return { target, sent, pending: Number(p.n), error: msg };
      }
    }
  }
}

/** Send all pending writes for one target. Concurrent callers share the same run. */
function drain(target) {
  const prev = draining[target] || Promise.resolve();
  const run = prev.catch(() => {}).then(() => drainOnce(target));
  draining[target] = run;
  return run;
}

/** Apply a write copied from another node (last-writer-wins, idempotent). */
async function applyRemote(entry) {
  const { txn_id, origin_node, op, trans_id, payload, version } = entry;
  if (!txn_id || !op || !trans_id || !version) throw Object.assign(new Error('Bad replication message'), { status: 400 });
  if (payload && !storesRow(payload.trans_date)) {
    throw Object.assign(new Error(`Node ${NODE_ID} does not store rows dated ${payload.trans_date}`), { status: 400 });
  }
  return withTransaction(null, async (conn) => {
    const [[dup]] = await conn.query('SELECT result FROM applied_log WHERE txn_id = ?', [txn_id]);
    if (dup) return { result: dup.result, duplicate: true };

    await conn.query('SELECT trans_id FROM trans WHERE trans_id = ? FOR UPDATE', [trans_id]);
    const [[ver]] = await conn.query('SELECT version, origin_node FROM trans_version WHERE trans_id = ? FOR UPDATE', [trans_id]);
    const localV = ver ? Number(ver.version) : 0;
    const localO = ver ? Number(ver.origin_node) : 0;
    // newer version wins; on an exact tie the lower node number wins
    const incomingWins = version > localV || (version === localV && origin_node < localO);

    if (incomingWins) {
      if (op === 'DELETE') {
        await conn.query('DELETE FROM trans WHERE trans_id = ?', [trans_id]);
      } else {
        await conn.query(
          `INSERT INTO trans (trans_id, account_id, trans_date, type, amount, balance) VALUES (?,?,?,?,?,?)
           ON DUPLICATE KEY UPDATE account_id = VALUES(account_id), trans_date = VALUES(trans_date),
             type = VALUES(type), amount = VALUES(amount), balance = VALUES(balance)`,
          [trans_id, payload.account_id, payload.trans_date, payload.type, payload.amount, payload.balance],
        );
      }
      await conn.query(
        `INSERT INTO trans_version (trans_id, version, origin_node, deleted) VALUES (?,?,?,?)
         ON DUPLICATE KEY UPDATE version = VALUES(version), origin_node = VALUES(origin_node), deleted = VALUES(deleted)`,
        [trans_id, version, origin_node, op === 'DELETE' ? 1 : 0],
      );
    }
    const result = incomingWins ? 'APPLIED' : 'SKIPPED_OLDER';
    await conn.query('INSERT INTO applied_log (txn_id, origin_node, op, trans_id, version, result) VALUES (?,?,?,?,?,?)',
      [txn_id, origin_node, op, trans_id, version, result]);
    return { result };
  });
}

/** Nodes that copy writes TO this node */
function sources() {
  return NODE_ID === 1 ? [2, 3] : [1];
}
/** Nodes this node copies writes TO */
function targets() {
  return NODE_ID === 1 ? [2, 3] : [1];
}

/** Catch up after coming back online: ask each source to send what we missed, then send our own backlog. */
async function recover(reason) {
  state.log('recovery', `Node ${NODE_ID} is back (${reason}); asking Node ${sources().join(' and ')} for missed writes`);
  const results = [];
  for (const s of sources()) {
    try {
      const r = await post(s, `/api/recovery/push-to/${NODE_ID}`, {}, 60000);
      results.push({ from: s, received: r.sent, stillPending: r.pending ?? 0, ...(r.error ? { error: r.error } : {}) });
      state.log('recovery', `Received ${r.sent} missed write(s) from Node ${s}${r.error ? ` (stopped: ${r.error})` : ''}`);
    } catch (err) {
      results.push({ from: s, error: errText(err) });
      state.log('recovery', `Node ${s} unreachable during recovery (${errText(err)}); its retry timer will deliver later`);
    }
  }
  const own = await Promise.all(targets().map((t) => drain(t)));
  return { sources: results, ownBacklog: own };
}

function startRetryTimer() {
  setInterval(async () => {
    if (!state.isOnline()) return;
    try {
      const [rows] = await pool.query("SELECT DISTINCT target_node FROM replication_log WHERE status = 'PENDING'");
      for (const r of rows) {
        const before = await drain(r.target_node);
        if (before.sent > 0) state.log('retry', `Retry delivered ${before.sent} queued write(s) to Node ${r.target_node}`);
      }
    } catch (err) {
      console.error('retry timer:', err.message);
    }
  }, RETRY_INTERVAL_MS).unref();
}

async function queueSummary() {
  const [rows] = await pool.query(
    "SELECT target_node, SUM(status = 'PENDING') AS pending, SUM(status = 'DONE') AS done FROM replication_log GROUP BY target_node",
  );
  return rows.map((r) => ({ target_node: r.target_node, pending: Number(r.pending), done: Number(r.done) }));
}

module.exports = { drain, applyRemote, recover, startRetryTimer, queueSummary, post, get, errText, targets, sources };
