const path = require('path');
const express = require('express');
const { NODE_ID, PORT, PEERS, SPLIT_YEAR, DEFAULT_ISOLATION, ISOLATION_LEVELS } = require('./src/config');
const { pool } = require('./src/db');
const repo = require('./src/repository');
const repl = require('./src/replication');
const { fragmentRange } = require('./src/partition');
const state = require('./src/state');

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const wrap = (fn) => (req, res) => fn(req, res).catch((err) => {
  const status = err.status || 500;
  if (status >= 500) console.error(err);
  res.status(status).json({ error: err.sqlMessage || err.message, code: err.code });
});

// ---------- always available (even when simulating a failure) ----------
app.get('/api/health', (req, res) => res.json({ node: NODE_ID, online: state.isOnline() }));
app.get('/api/events', (req, res) => res.json(state.events()));

app.post('/api/admin/online', wrap(async (req, res) => {
  const want = !!req.body.online;
  const was = state.isOnline();
  state.setOnline(want);
  if (was && !want) {
    state.log('failure', `Node ${NODE_ID} is now OFFLINE (simulated crash): refusing requests and replication`);
    return res.json({ node: NODE_ID, online: false });
  }
  if (!was && want) {
    const recovery = await repl.recover('switched back online');
    return res.json({ node: NODE_ID, online: true, recovery });
  }
  res.json({ node: NODE_ID, online: want, unchanged: true });
}));

// ---------- everything below behaves as "crashed" while offline ----------
app.use('/api', (req, res, next) => {
  if (state.isOnline()) return next();
  res.status(503).json({ error: `Node ${NODE_ID} is offline (simulated failure)` });
});

app.get('/api/status', wrap(async (req, res) => {
  const counts = {};
  const [[all]] = await pool.query('SELECT COUNT(*) AS n FROM trans');
  counts.total = Number(all.n);
  const peers = await Promise.all(Object.entries(PEERS).filter(([id]) => Number(id) !== NODE_ID).map(async ([id, url]) => {
    try {
      const h = await repl.get(Number(id), '/api/health', 1500);
      return { node: Number(id), url, reachable: true, online: h.online };
    } catch (err) {
      return { node: Number(id), url, reachable: false, online: false, error: repl.errText(err) };
    }
  }));
  res.json({
    node: NODE_ID,
    online: state.isOnline(),
    role: NODE_ID === 1 ? 'Central node (all rows)' : `Fragment node (${NODE_ID === 2 ? `before ${SPLIT_YEAR}` : `${SPLIT_YEAR} onwards`})`,
    defaultIsolation: DEFAULT_ISOLATION,
    isolationLevels: ISOLATION_LEVELS,
    splitYear: SPLIT_YEAR,
    rows: counts.total,
    queue: await repl.queueSummary(),
    peers,
  });
}));

// ---------- data ----------
app.get('/api/trans', wrap(async (req, res) => res.json(await repo.listRows(req.query))));

app.get('/api/trans/:id', wrap(async (req, res) => {
  const r = await repo.readRow(Number(req.params.id), { isolation: req.query.isolation, readDelayMs: Number(req.query.readDelayMs) || 0 });
  res.json({ node: NODE_ID, ...r });
}));

async function writeAndReplicate(req, res, op) {
  const holdMs = Number(req.body.holdMs ?? req.query.holdMs) || 0;
  const isolation = req.body.isolation || req.query.isolation;
  const local = await repo.writeLocal({
    op, transId: req.params.id || req.body.trans_id, data: req.body.data || req.body, isolation, holdMs,
  });
  // the write is committed locally; now try to copy it right away
  const replication = await Promise.all(local.targets.map((t) => repl.drain(t)));
  res.status(op === 'INSERT' ? 201 : 200).json({ node: NODE_ID, ...local, replication });
}

app.post('/api/trans', wrap((req, res) => writeAndReplicate(req, res, 'INSERT')));
app.put('/api/trans/:id', wrap((req, res) => writeAndReplicate(req, res, 'UPDATE')));
app.delete('/api/trans/:id', wrap((req, res) => writeAndReplicate(req, res, 'DELETE')));

// ---------- replication (node to node) ----------
app.post('/api/replicate', wrap(async (req, res) => res.json(await repl.applyRemote(req.body))));

app.post('/api/recovery/push-to/:node', wrap(async (req, res) => {
  const target = Number(req.params.node);
  if (!repl.targets().includes(target)) return res.status(400).json({ error: `Node ${NODE_ID} does not replicate to Node ${target}` });
  const r = await repl.drain(target);
  if (r.sent) state.log('recovery', `Sent ${r.sent} missed write(s) to recovering Node ${target}`);
  res.json(r);
}));

app.post('/api/admin/retry', wrap(async (req, res) => res.json(await Promise.all(repl.targets().map((t) => repl.drain(t))))));

app.get('/api/replication-log', wrap(async (req, res) => {
  const where = req.query.status ? 'WHERE status = ?' : '';
  const [rows] = await pool.query(
    `SELECT log_id, txn_id, target_node, op, trans_id, status, attempts, last_error, created_at, done_at
     FROM replication_log ${where} ORDER BY log_id DESC LIMIT ?`,
    [...(req.query.status ? [req.query.status] : []), Math.min(Number(req.query.limit) || 50, 500)],
  );
  res.json(rows);
}));

app.get('/api/applied-log', wrap(async (req, res) => {
  const [rows] = await pool.query('SELECT * FROM applied_log ORDER BY applied_at DESC LIMIT ?', [Math.min(Number(req.query.limit) || 50, 500)]);
  res.json(rows);
}));

// ---------- consistency check ----------
app.get('/api/checksum', wrap(async (req, res) => {
  const f = Number(req.query.fragment);
  if (![2, 3].includes(f)) return res.status(400).json({ error: 'fragment must be 2 or 3' });
  res.json({ node: NODE_ID, fragment: f, ...(await repo.fragmentChecksum(fragmentRange(f))) });
}));

app.get('/api/consistency', wrap(async (req, res) => {
  const fragments = NODE_ID === 1 ? [2, 3] : [NODE_ID];
  const out = [];
  for (const f of fragments) {
    const mine = await repo.fragmentChecksum(fragmentRange(f));
    const otherNode = NODE_ID === 1 ? f : 1;
    let other;
    try {
      other = await repl.get(otherNode, `/api/checksum?fragment=${f}`, 60000);
    } catch (err) {
      other = { error: repl.errText(err) };
    }
    out.push({
      fragment: f,
      [`node${NODE_ID}`]: mine,
      [`node${otherNode}`]: other,
      match: !other.error && mine.row_count === other.row_count && mine.checksum === other.checksum,
    });
  }
  res.json({ node: NODE_ID, consistent: out.every((o) => o.match), fragments: out });
}));

app.listen(PORT, async () => {
  state.log('startup', `Node ${NODE_ID} listening on port ${PORT} (default isolation: ${DEFAULT_ISOLATION})`);
  repl.startRetryTimer();
  // a restarted node catches up right away, same as switching back online
  setTimeout(() => repl.recover('process started').catch((e) => console.error(e.message)), 1000);
});
