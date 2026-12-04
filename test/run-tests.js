/**
 * STADVDB MCO2 test script: runs all 7 cases against the 3 live nodes and logs the results.
 *
 *   Step 2 (concurrency), run under each isolation level:
 *     C1  two or more nodes read the same item at the same time
 *     C2  one node writes an item while other nodes read it
 *     C3  two or more nodes write the same item at the same time
 *   Step 3 (failure and recovery), run under the nodes' default isolation level:
 *     R1  copying a write from Node 2/3 to Node 1 fails (Node 1 down)
 *     R2  Node 1 comes back and catches up on the writes it missed
 *     R3  copying a write from Node 1 to Node 2/3 fails (Node 2/3 down)
 *     R4  Node 2/3 comes back and catches up on the writes it missed
 *
 * Usage:
 *   NODE1=http://<ip1>:3000 NODE2=http://<ip2>:3000 NODE3=http://<ip3>:3000 node test/run-tests.js
 * Options (env): RUNS=3   LEVELS="READ COMMITTED,SERIALIZABLE"   ONLY=C1,C2,R1 ...
 * Output: test/results/<timestamp>/  results.csv, summary.md, raw.json
 */
const fs = require('fs');
const path = require('path');

const NODES = {
  1: (process.env.NODE1 || 'http://127.0.0.1:3001').replace(/\/+$/, ''),
  2: (process.env.NODE2 || 'http://127.0.0.1:3002').replace(/\/+$/, ''),
  3: (process.env.NODE3 || 'http://127.0.0.1:3003').replace(/\/+$/, ''),
};
const RUNS = Number(process.env.RUNS) || 3;
const LEVELS = (process.env.LEVELS || 'READ UNCOMMITTED,READ COMMITTED,REPEATABLE READ,SERIALIZABLE').split(',').map((s) => s.trim());
const ONLY = process.env.ONLY ? new Set(process.env.ONLY.split(',').map((s) => s.trim().toUpperCase())) : null;
const SPLIT_YEAR = Number(process.env.SPLIT_YEAR) || 1997;
const HOLD_MS = Number(process.env.HOLD_MS) || 2000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const results = [];
const raw = [];

async function call(node, method, p, body) {
  const t0 = Date.now();
  try {
    const res = await fetch(NODES[node] + p, {
      method,
      headers: { 'Content-Type': 'application/json' },
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(90000),
    });
    const json = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, json, ms: Date.now() - t0, start: t0 };
  } catch (err) {
    return { ok: false, status: 0, json: { error: err.message }, ms: Date.now() - t0, start: t0 };
  }
}
async function must(node, method, p, body) {
  const r = await call(node, method, p, body);
  if (!r.ok) throw new Error(`Node ${node} ${method} ${p} -> ${r.status} ${r.json.error || ''}`);
  return r.json;
}
const read = (node, id, q = {}) => call(node, 'GET', `/api/trans/${id}?${new URLSearchParams(q)}`);

function record(caseId, run, isolation, pass, metrics, notes) {
  const row = { case: caseId, run, isolation: isolation || '(default)', pass: pass ? 'PASS' : 'FAIL', ...metrics, notes: notes || '' };
  results.push(row);
  console.log(`${row.pass}  ${caseId} run ${run}  ${row.isolation.padEnd(16)} ${JSON.stringify(metrics)} ${notes || ''}`);
}

async function setOnline(node, online) { return must(node, 'POST', '/api/admin/online', { online }); }

async function ensureAllOnline() {
  for (const n of [1, 2, 3]) {
    const h = await must(n, 'GET', '/api/health');
    if (!h.online) await setOnline(n, true);
  }
}

/** Wait until every node has delivered its queue (or time runs out) */
async function waitForQueues(timeoutMs = 20000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    let pending = 0;
    for (const n of [1, 2, 3]) {
      const s = await call(n, 'GET', '/api/status');
      if (s.ok) pending += s.json.queue.reduce((a, q) => a + q.pending, 0);
    }
    if (pending === 0) return true;
    await call(1, 'POST', '/api/admin/retry');
    await call(2, 'POST', '/api/admin/retry');
    await call(3, 'POST', '/api/admin/retry');
    await sleep(500);
  }
  return false;
}

let rowSeq = 0;
/** Make a fresh test row in a fragment (through Node 1, so it lands on Node 1 and the fragment node) */
async function makeRow(fragment) {
  rowSeq += 1;
  const year = fragment === 2 ? SPLIT_YEAR - 2 : SPLIT_YEAR + 1;
  const r = await must(1, 'POST', '/api/trans', {
    account_id: 9000 + rowSeq, trans_date: `${year}-06-15`, type: 'Credit', amount: 1000, balance: 5000,
  });
  await waitForQueues();
  return r.trans_id;
}
async function dropRow(id) {
  await call(1, 'DELETE', `/api/trans/${id}`, {});
}
const amountOf = (r) => (r && r.json && r.json.row ? r.json.row.amount : null);

// ======================= STEP 2: CONCURRENCY =======================

async function caseC1(run, isolation) {
  const x2 = await makeRow(2);
  const x3 = await makeRow(3);
  // 4 reads fired at the same moment: Node 1 + Node 2 read x2, Node 1 + Node 3 read x3
  const reads = await Promise.all([read(1, x2, { isolation }), read(2, x2, { isolation }), read(1, x3, { isolation }), read(3, x3, { isolation })]);
  const allOk = reads.every((r) => r.ok);
  const sameX2 = JSON.stringify(reads[0].json.row) === JSON.stringify(reads[1].json.row);
  const sameX3 = JSON.stringify(reads[2].json.row) === JSON.stringify(reads[3].json.row);
  const maxMs = Math.max(...reads.map((r) => r.ms));
  const spread = Math.max(...reads.map((r) => r.start)) - Math.min(...reads.map((r) => r.start));
  raw.push({ case: 'C1', run, isolation, reads: reads.map((r) => r.json) });
  record('C1', run, isolation, allOk && sameX2 && sameX3, {
    readers: 4, all_ok: allOk, same_value: sameX2 && sameX3, max_read_ms: maxMs, start_spread_ms: spread,
  }, 'Node1+Node2 read a 1995 row and Node1+Node3 read a 1998 row at the same time');
  await dropRow(x2); await dropRow(x3);
}

async function caseC2(run, isolation) {
  const x = await makeRow(2);
  const before = 1000;
  const after = 1000 + run * 111;
  // Node 1 updates x and keeps its transaction open for HOLD_MS before committing (then copies to Node 2)
  const writer = call(1, 'PUT', `/api/trans/${x}`, { amount: after, isolation, holdMs: HOLD_MS });
  await sleep(300);
  // while it is uncommitted: a reader on Node 1 (same node) and on Node 2 (other node);
  // each reads, waits, then reads again inside the same transaction
  const reDelay = HOLD_MS + 800;
  const [w, rLocal, rRemote] = await Promise.all([
    writer, read(1, x, { isolation, readDelayMs: reDelay }), read(2, x, { isolation, readDelayMs: reDelay }),
  ]);
  await waitForQueues();
  const final1 = amountOf(await read(1, x));
  const final2 = amountOf(await read(2, x));

  const label = (v) => (v === before ? 'old' : v === after ? 'new' : String(v));
  const first1 = rLocal.json.row ? rLocal.json.row.amount : null;
  const second1 = rLocal.json.secondRead ? rLocal.json.secondRead.amount : null;
  const first2 = rRemote.json.row ? rRemote.json.row.amount : null;
  const second2 = rRemote.json.secondRead ? rRemote.json.secondRead.amount : null;
  // dirty read = saw the new value BEFORE the writer had committed it
  // (Node 2 can only get the value by replication, which happens after the commit)
  const commitAt = w.json.committedAt;
  const dirty1 = first1 === after && rLocal.json.firstReadAt < commitAt;
  const dirty2 = first2 === after && rRemote.json.firstReadAt < commitAt;
  const dirty = dirty1 || dirty2;
  const blocked = rLocal.json.firstReadMs > 500 || rRemote.json.firstReadMs > 500;
  const nonRepeatable = first1 !== second1 || first2 !== second2;
  const converged = final1 === after && final2 === after;
  raw.push({ case: 'C2', run, isolation, writer: w.json, readerNode1: rLocal.json, readerNode2: rRemote.json });
  record('C2', run, isolation, w.ok && rLocal.ok && rRemote.ok && converged, {
    writer_ms: w.ms,
    node1_reads: `${label(first1)}->${label(second1)}`,
    node1_first_read_ms: rLocal.json.firstReadMs,
    node2_reads: `${label(first2)}->${label(second2)}`,
    node2_first_read_ms: rRemote.json.firstReadMs,
    dirty_read: dirty,
    reader_blocked: blocked,
    non_repeatable_read: nonRepeatable,
    converged,
  }, `Node1 writes (held ${HOLD_MS} ms); Node1 and Node2 read during and after`);
  await dropRow(x);
}

async function caseC3(run, isolation) {
  const x2 = await makeRow(2);
  const x3 = await makeRow(3);
  const v = (node) => 2000 + node * 100 + run; // every writer writes a different amount
  const writes = await Promise.all([
    call(1, 'PUT', `/api/trans/${x2}`, { amount: v(1), isolation, holdMs: 1000 }),
    call(2, 'PUT', `/api/trans/${x2}`, { amount: v(2), isolation, holdMs: 1000 }),
    call(1, 'PUT', `/api/trans/${x3}`, { amount: v(1), isolation, holdMs: 1000 }),
    call(3, 'PUT', `/api/trans/${x3}`, { amount: v(3), isolation, holdMs: 1000 }),
  ]);
  const drained = await waitForQueues();
  const a = await Promise.all([read(1, x2), read(2, x2), read(1, x3), read(3, x3)]).then((r) => r.map(amountOf));
  const converged = a[0] === a[1] && a[2] === a[3];
  const winner = (amt) => ({ [v(1)]: 'Node1', [v(2)]: 'Node2', [v(3)]: 'Node3' }[amt] || String(amt));
  const committed = writes.filter((w) => w.ok).length;
  // last-writer-wins: higher version wins, a tie goes to the lower node number (Node 1)
  const lastVersion2 = writes[0].json.version >= writes[1].json.version ? 'Node1' : 'Node2';
  const lastVersion3 = writes[2].json.version >= writes[3].json.version ? 'Node1' : 'Node3';
  raw.push({ case: 'C3', run, isolation, writes: writes.map((w) => w.json), finals: a });
  record('C3', run, isolation, committed === 4 && converged && drained && winner(a[0]) === lastVersion2 && winner(a[2]) === lastVersion3, {
    writes_committed: `${committed}/4`,
    max_write_ms: Math.max(...writes.map((w) => w.ms)),
    retries: writes.reduce((s, w) => s + ((w.json.attempts || 1) - 1), 0),
    x2_final: `${winner(a[0])}=${winner(a[1])}`,
    x3_final: `${winner(a[2])}=${winner(a[3])}`,
    converged,
    winner_is_latest: winner(a[0]) === lastVersion2 && winner(a[2]) === lastVersion3,
  }, 'Node1+Node2 update the same 1995 row and Node1+Node3 the same 1998 row at once');
  await dropRow(x2); await dropRow(x3);
}

/**
 * Isolation-level workload (supports the choice of level; not one of the 7 graded cases):
 * 60 operations fired at once on all 3 nodes against 4 hot rows: 60% reads, 25% updates, 15% inserts.
 */
async function isolationWorkload(run, isolation) {
  const hot = [await makeRow(2), await makeRow(2), await makeRow(3), await makeRow(3)];
  const ops = [];
  for (let i = 0; i < 60; i += 1) {
    const id = hot[i % 4];
    const frag = i % 4 < 2 ? 2 : 3;
    const node = i % 3 === 0 ? 1 : frag; // spread the work over Node 1 and the owning fragment node
    const roll = (i * 37) % 100;
    if (roll < 60) ops.push(read(node, id, { isolation, readDelayMs: 50 }).then((r) => ({ kind: 'read', ...r })));
    else if (roll < 85) ops.push(call(node, 'PUT', `/api/trans/${id}`, { amount: 3000 + i, isolation, holdMs: 50 }).then((r) => ({ kind: 'update', ...r })));
    else {
      const year = frag === 2 ? SPLIT_YEAR - 1 : SPLIT_YEAR + 1;
      ops.push(call(node, 'POST', '/api/trans', { account_id: 8800, trans_date: `${year}-01-0${1 + (i % 9)}`, type: 'Debit (Withdrawal)', amount: 1, balance: 1, isolation, holdMs: 50 })
        .then((r) => ({ kind: 'insert', ...r })));
    }
  }
  const t0 = Date.now();
  const done = await Promise.all(ops);
  const wallMs = Date.now() - t0;
  await waitForQueues();
  const cons = await consistent();
  const errors = done.filter((d) => !d.ok);
  const avg = (k) => Math.round(done.filter((d) => d.kind === k && d.ok).reduce((a, d) => a + d.ms, 0) / Math.max(1, done.filter((d) => d.kind === k && d.ok).length));
  record('ISO', run, isolation, errors.length === 0 && cons, {
    ops: done.length, wall_ms: wallMs, ops_per_s: Math.round((done.length / wallMs) * 1000),
    avg_read_ms: avg('read'), avg_update_ms: avg('update'), avg_insert_ms: avg('insert'),
    retries: done.reduce((a, d) => a + ((d.json.attempts || 1) - 1), 0), errors: errors.length, consistent: cons,
  }, '60 mixed reads/updates/inserts at once on 4 hot rows');
  raw.push({ case: 'ISO', run, isolation, errors: errors.map((e) => e.json) });
  for (const d of done) if (d.kind === 'insert' && d.ok) await dropRow(d.json.trans_id);
  for (const id of hot) await dropRow(id);
  await waitForQueues();
}

// ======================= STEP 3: FAILURE AND RECOVERY =======================

async function pendingTo(fromNode, target) {
  const s = await must(fromNode, 'GET', '/api/status');
  const q = s.queue.find((x) => x.target_node === target);
  return q ? q.pending : 0;
}
async function consistent() {
  const r = await call(1, 'GET', '/api/consistency');
  return r.ok && r.json.consistent;
}

async function recoveryRun(run) {
  const F = run % 2 === 1 ? 2 : 3; // fragment node used this run: 2, 3, 2, ...
  const x = await makeRow(F);

  // ---- R1: Node 1 down, writes on Node F cannot be copied ----
  await setOnline(1, false);
  const u1 = await call(F, 'PUT', `/api/trans/${x}`, { amount: 1500 + run });
  const year = F === 2 ? SPLIT_YEAR - 3 : SPLIT_YEAR;
  const i1 = await call(F, 'POST', '/api/trans', { account_id: 7000 + run, trans_date: `${year}-02-02`, type: 'Debit (Withdrawal)', amount: 50, balance: 60 });
  const y = i1.json.trans_id;
  await sleep(1500); // let the retry timer try (and fail) again
  const pend1 = await pendingTo(F, 1);
  const n1Down = (await call(1, 'GET', `/api/trans/${x}`)).status === 503;
  const fHas = amountOf(await read(F, x)) === 1500 + run && (await read(F, y)).json.row !== null;
  const r1failed = (u1.json.replication || []).some((r) => r.error) && (i1.json.replication || []).some((r) => r.error);
  record('R1', run, null, u1.ok && i1.ok && pend1 >= 2 && n1Down && fHas && r1failed, {
    fragment_node: F, writes_committed_on_fragment: u1.ok && i1.ok, copy_failed: r1failed, queued_for_node1: pend1, node1_unreachable: n1Down,
  }, `Node 1 offline; UPDATE + INSERT made on Node ${F}`);

  // ---- R2: Node 1 comes back and catches up ----
  const t0 = Date.now();
  const back = await setOnline(1, true);
  const catchUpMs = Date.now() - t0;
  const got = back.recovery.sources.find((s) => s.from === F) || {};
  const n1x = amountOf(await read(1, x));
  const n1y = (await read(1, y)).json.row;
  const pend2 = await pendingTo(F, 1);
  const cons2 = await consistent();
  record('R2', run, null, n1x === 1500 + run && !!n1y && pend2 === 0 && cons2, {
    fragment_node: F, writes_received: got.received, catch_up_ms: catchUpMs, node1_has_update: n1x === 1500 + run, node1_has_insert: !!n1y, still_queued: pend2, consistent: cons2,
  }, `Node 1 back online; pulled missed writes from Node ${F}`);

  // ---- R3: Node F down, writes on Node 1 cannot be copied ----
  await setOnline(F, false);
  const u3 = await call(1, 'PUT', `/api/trans/${x}`, { amount: 1600 + run });
  const i3 = await call(1, 'POST', '/api/trans', { account_id: 7100 + run, trans_date: `${year}-03-03`, type: 'Credit', amount: 70, balance: 80 });
  const z = i3.json.trans_id;
  await sleep(1500);
  const pend3 = await pendingTo(1, F);
  const fDown = (await call(F, 'GET', `/api/trans/${x}`)).status === 503;
  const n1Has = amountOf(await read(1, x)) === 1600 + run && (await read(1, z)).json.row !== null;
  const r3failed = (u3.json.replication || []).some((r) => r.error) && (i3.json.replication || []).some((r) => r.error);
  record('R3', run, null, u3.ok && i3.ok && pend3 >= 2 && fDown && n1Has && r3failed, {
    fragment_node: F, writes_committed_on_node1: u3.ok && i3.ok, copy_failed: r3failed, queued_for_fragment: pend3, fragment_unreachable: fDown,
  }, `Node ${F} offline; UPDATE + INSERT made on Node 1`);

  // ---- R4: Node F comes back and catches up ----
  const t1 = Date.now();
  const back4 = await setOnline(F, true);
  const catchUp4 = Date.now() - t1;
  const got4 = back4.recovery.sources.find((s) => s.from === 1) || {};
  const fx = amountOf(await read(F, x));
  const fz = (await read(F, z)).json.row;
  const pend4 = await pendingTo(1, F);
  const cons4 = await consistent();
  record('R4', run, null, fx === 1600 + run && !!fz && pend4 === 0 && cons4, {
    fragment_node: F, writes_received: got4.received, catch_up_ms: catchUp4, fragment_has_update: fx === 1600 + run, fragment_has_insert: !!fz, still_queued: pend4, consistent: cons4,
  }, `Node ${F} back online; pulled missed writes from Node 1`);

  raw.push({ case: 'R1-R4', run, fragment: F, u1: u1.json, i1: i1.json, back: back.json || back, u3: u3.json, i3: i3.json, back4 });
  for (const id of [x, y, z]) await dropRow(id);
  await waitForQueues();
}

// ======================= REPORTING =======================

function toCsv(rows) {
  const cols = [...new Set(rows.flatMap((r) => Object.keys(r)))];
  const cell = (v) => (v === undefined ? '' : /[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v));
  return [cols.join(','), ...rows.map((r) => cols.map((c) => cell(r[c])).join(','))].join('\n');
}

function toMarkdown(rows, meta) {
  let md = `# MCO2 test results\n\nRun at ${meta.started} (${meta.durationS} s). Nodes: ${Object.values(NODES).join(', ')}\n\n`;
  md += `Passed ${rows.filter((r) => r.pass === 'PASS').length} of ${rows.length} runs.\n`;
  for (const id of ['C1', 'C2', 'C3', 'ISO', 'R1', 'R2', 'R3', 'R4']) {
    const rs = rows.filter((r) => r.case === id);
    if (!rs.length) continue;
    const cols = [...new Set(rs.flatMap((r) => Object.keys(r)))].filter((c) => c !== 'case' && c !== 'notes');
    md += `\n## ${id}: ${rs[0].notes}\n\n| ${cols.join(' | ')} |\n|${cols.map(() => '---').join('|')}|\n`;
    for (const r of rs) md += `| ${cols.map((c) => String(r[c] ?? '')).join(' | ')} |\n`;
  }
  return md;
}

(async () => {
  const started = new Date();
  console.log(`Nodes: ${JSON.stringify(NODES)}  runs: ${RUNS}  levels: ${LEVELS.join(' / ')}\n`);
  await ensureAllOnline();
  await waitForQueues();
  const want = (id) => !ONLY || ONLY.has(id);
  try {
    for (const level of LEVELS) {
      for (let run = 1; run <= RUNS; run += 1) {
        if (want('C1')) await caseC1(run, level);
        if (want('C2')) await caseC2(run, level);
        if (want('C3')) await caseC3(run, level);
        if (want('ISO')) await isolationWorkload(run, level);
      }
    }
    if (['R1', 'R2', 'R3', 'R4'].some(want)) {
      for (let run = 1; run <= RUNS; run += 1) await recoveryRun(run);
    }
  } catch (err) {
    console.error('\nTest run stopped:', err.message);
  } finally {
    await ensureAllOnline().catch(() => {});
  }
  const durationS = Math.round((Date.now() - started) / 1000);
  const stamp = started.toISOString().replace(/[:.]/g, '-').slice(0, 19);
  const dir = path.join(__dirname, 'results', stamp);
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, 'results.csv'), toCsv(results));
  fs.writeFileSync(path.join(dir, 'summary.md'), toMarkdown(results, { started: started.toISOString(), durationS }));
  fs.writeFileSync(path.join(dir, 'raw.json'), JSON.stringify(raw, null, 2));
  const failed = results.filter((r) => r.pass !== 'PASS').length;
  console.log(`\n${results.length - failed}/${results.length} passed. Results saved in ${dir}`);
  process.exitCode = failed ? 1 : 0;
})();
