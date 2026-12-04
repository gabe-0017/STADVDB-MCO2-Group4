const $ = (s) => document.querySelector(s);
const TYPES = ['Credit', 'Debit (Withdrawal)'];
let status = null;
let page = 1;
let editing = null; // trans_id being edited, or null when inserting

function esc(v) {
  return String(v ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}
function money(n) { return Number(n).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 }); }

function toast(msg, bad) {
  const t = $('#toast');
  t.textContent = msg;
  t.className = `toast ${bad ? 'bad' : ''}`;
  t.hidden = false;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { t.hidden = true; }, 4000);
}

async function api(path, opts = {}) {
  const res = await fetch(path, {
    ...opts,
    headers: { 'Content-Type': 'application/json' },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(json.error || `HTTP ${res.status}`);
  return json;
}

const opts = () => ({ isolation: $('#opt-isolation').value, holdMs: Number($('#opt-hold').value) || 0 });

function showResult(obj) { $('#result').textContent = JSON.stringify(obj, null, 2); }

// ---------- status bar ----------
async function loadStatus() {
  try {
    const h = await api('/api/health');
    $('#node-name').textContent = `Node ${h.node}`;
    document.title = `Node ${h.node} · MCO2`;
    setOnlineUI(h.online);
    if (!h.online) return;
    status = await api('/api/status');
    $('#node-role').textContent = `${status.role} · ${status.rows.toLocaleString()} rows`;
    $('#peers').innerHTML = status.peers.map((p) => `<span class="peer ${p.online ? 'up' : 'down'}" title="${esc(p.url)}${p.error ? ` · ${esc(p.error)}` : ''}">Node ${p.node} ${p.online ? 'up' : 'down'}</span>`).join('');
    const pending = status.queue.reduce((s, q) => s + q.pending, 0);
    $('#queue-summary').textContent = status.queue.map((q) => `to Node ${q.target_node}: ${q.pending} pending, ${q.done} done`).join(' · ') || 'No writes yet';
    document.querySelector('[data-tab="repl"]').textContent = pending ? `Replication (${pending} pending)` : 'Replication';
    const sel = $('#opt-isolation');
    if (!sel.options.length) {
      sel.innerHTML = status.isolationLevels.map((l) => `<option ${l === status.defaultIsolation ? 'selected' : ''}>${l}</option>`).join('');
    }
  } catch (err) {
    $('#node-role').textContent = err.message;
  }
}

function setOnlineUI(online) {
  const b = $('#online-badge');
  b.textContent = online ? 'ONLINE' : 'OFFLINE';
  b.className = `badge ${online ? 'up' : 'down'}`;
  $('#toggle-online').textContent = online ? 'Simulate crash' : 'Bring back online';
  $('#toggle-online').dataset.online = online ? '1' : '0';
  document.body.classList.toggle('offline', !online);
}

$('#toggle-online').addEventListener('click', async () => {
  const goOnline = $('#toggle-online').dataset.online !== '1';
  try {
    const r = await api('/api/admin/online', { method: 'POST', body: { online: goOnline } });
    showResult(r);
    toast(goOnline ? 'Back online, caught up on missed writes' : 'Node is now offline');
    refreshAll();
  } catch (err) { toast(err.message, true); }
});

// ---------- browse ----------
function filters() {
  const f = Object.fromEntries(new FormData($('#filter-form')));
  Object.keys(f).forEach((k) => { if (!f[k]) delete f[k]; });
  return f;
}

async function loadRows() {
  try {
    const q = new URLSearchParams({ ...filters(), page, limit: 25, isolation: $('#opt-isolation').value || '' });
    const r = await api(`/api/trans?${q}`);
    $('#rows').innerHTML = r.rows.map((row) => `
      <tr>
        <td class="mono">${row.trans_id}</td><td class="mono">${row.account_id}</td><td class="mono">${row.trans_date}</td>
        <td>${esc(row.type)}</td><td class="num mono">${money(row.amount)}</td><td class="num mono">${money(row.balance)}</td>
        <td class="actions"><button class="link" data-edit='${esc(JSON.stringify(row))}'>Edit</button>
            <button class="link danger" data-del="${row.trans_id}">Delete</button></td>
      </tr>`).join('') || '<tr><td colspan="7" class="muted">No rows match.</td></tr>';
    $('#page-label').textContent = `Page ${page}`;
    $('#prev').disabled = page <= 1;
    $('#next').disabled = r.rows.length < r.limit;
  } catch (err) {
    $('#rows').innerHTML = `<tr><td colspan="7" class="muted">${esc(err.message)}</td></tr>`;
  }
}

$('#filter-form').addEventListener('submit', (e) => { e.preventDefault(); page = 1; loadRows(); });
$('#clear-filters').addEventListener('click', () => { $('#filter-form').reset(); page = 1; loadRows(); });
$('#prev').addEventListener('click', () => { page -= 1; loadRows(); });
$('#next').addEventListener('click', () => { page += 1; loadRows(); });

$('#rows').addEventListener('click', async (e) => {
  const edit = e.target.dataset.edit;
  const del = e.target.dataset.del;
  if (edit) startEdit(JSON.parse(edit));
  if (del) {
    if (!window.confirm(`Delete trans_id ${del}? The delete is copied to the other node.`)) return;
    try {
      const r = await api(`/api/trans/${del}`, { method: 'DELETE', body: opts() });
      showResult(r);
      toast(replicationText(r));
      refreshAll();
    } catch (err) { toast(err.message, true); }
  }
});

// ---------- insert / edit ----------
function startEdit(row) {
  editing = row.trans_id;
  const f = $('#row-form');
  for (const k of Object.keys(row)) if (f.elements[k]) f.elements[k].value = row[k];
  f.elements.trans_id.disabled = true;
  f.elements.trans_date.disabled = true; // partition key cannot change
  $('#form-title').textContent = `Edit trans_id ${row.trans_id}`;
  $('#save-btn').textContent = 'Save changes';
  $('#cancel-edit').hidden = false;
  f.scrollIntoView({ behavior: 'smooth', block: 'center' });
}
function stopEdit() {
  editing = null;
  const f = $('#row-form');
  f.reset();
  f.elements.trans_id.disabled = false;
  f.elements.trans_date.disabled = false;
  $('#form-title').textContent = 'Insert a row';
  $('#save-btn').textContent = 'Insert';
  $('#cancel-edit').hidden = true;
}
$('#cancel-edit').addEventListener('click', stopEdit);

function replicationText(r) {
  const parts = (r.replication || []).map((x) => (x.error ? `Node ${x.target}: queued (${x.error})` : `Node ${x.target}: copied`));
  return `${r.op} of ${r.trans_id} committed · ${parts.join(' · ')}`;
}

$('#row-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const data = Object.fromEntries(new FormData(e.target));
  const btn = $('#save-btn');
  btn.disabled = true;
  btn.textContent = opts().holdMs ? `Holding ${opts().holdMs} ms…` : 'Saving…';
  try {
    const r = editing
      ? await api(`/api/trans/${editing}`, { method: 'PUT', body: { data, ...opts() } })
      : await api('/api/trans', { method: 'POST', body: { ...data, trans_id: data.trans_id || undefined, ...opts() } });
    showResult(r);
    toast(replicationText(r), (r.replication || []).some((x) => x.error));
    stopEdit();
    refreshAll();
  } catch (err) {
    toast(err.message, true);
  } finally {
    btn.disabled = false;
    btn.textContent = editing ? 'Save changes' : 'Insert';
  }
});

$('#read-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const id = e.target.elements.id.value;
  const q = new URLSearchParams({ isolation: $('#opt-isolation').value, readDelayMs: $('#opt-reread').value || 0 });
  try { showResult(await api(`/api/trans/${id}?${q}`)); } catch (err) { toast(err.message, true); }
});

// ---------- replication tab ----------
async function loadRepl() {
  try {
    const [out, inn] = await Promise.all([api('/api/replication-log?limit=100'), api('/api/applied-log?limit=100')]);
    $('#outbox').innerHTML = out.map((r) => `<tr class="${r.status === 'PENDING' ? 'pending' : ''}">
      <td class="mono">${r.log_id}</td><td class="mono" title="${r.txn_id}">${r.txn_id.slice(0, 8)}</td><td>Node ${r.target_node}</td>
      <td>${r.op}</td><td class="mono">${r.trans_id}</td><td><span class="pill ${r.status.toLowerCase()}">${r.status}</span></td>
      <td class="num">${r.attempts}</td><td class="muted">${esc(r.last_error || '')}</td>
      <td class="mono small">${esc(r.created_at)}</td><td class="mono small">${esc(r.done_at || '')}</td></tr>`).join('')
      || '<tr><td colspan="10" class="muted">No writes made on this node yet.</td></tr>';
    $('#inbox').innerHTML = inn.map((r) => `<tr>
      <td class="mono" title="${r.txn_id}">${r.txn_id.slice(0, 8)}</td><td>Node ${r.origin_node}</td><td>${r.op}</td>
      <td class="mono">${r.trans_id}</td><td class="mono small">${r.version}</td>
      <td><span class="pill ${r.result === 'APPLIED' ? 'done' : 'pending'}">${r.result}</span></td><td class="mono small">${esc(r.applied_at)}</td></tr>`).join('')
      || '<tr><td colspan="7" class="muted">Nothing received yet.</td></tr>';
  } catch (err) {
    $('#outbox').innerHTML = `<tr><td colspan="10" class="muted">${esc(err.message)}</td></tr>`;
  }
}

$('#retry-now').addEventListener('click', async () => {
  try { showResult(await api('/api/admin/retry', { method: 'POST' })); refreshAll(); } catch (err) { toast(err.message, true); }
});
$('#check-consistency').addEventListener('click', async () => {
  const box = $('#consistency');
  box.hidden = false;
  box.textContent = 'Comparing row counts and checksums…';
  try {
    const r = await api('/api/consistency');
    box.textContent = `${r.consistent ? '✔ CONSISTENT' : '✘ NOT CONSISTENT'}\n\n${JSON.stringify(r.fragments, null, 2)}`;
  } catch (err) { box.textContent = err.message; }
});

// ---------- events ----------
async function loadEvents() {
  try {
    const ev = await api('/api/events');
    $('#events').innerHTML = ev.map((e) => `<li class="ev-${e.type}"><span class="mono small">${e.at.slice(11, 23)}</span> <b>${e.type}</b> ${esc(e.message)}</li>`).join('')
      || '<li class="muted">No events yet.</li>';
  } catch (err) { /* ignore */ }
}

// ---------- tabs and refresh ----------
document.querySelectorAll('.tab').forEach((t) => t.addEventListener('click', () => {
  document.querySelectorAll('.tab').forEach((x) => x.classList.toggle('active', x === t));
  document.querySelectorAll('.tab-panel').forEach((p) => { p.hidden = p.id !== `tab-${t.dataset.tab}`; });
  refreshAll();
}));

function refreshAll() {
  loadStatus();
  loadEvents();
  if (!$('#tab-data').hidden) loadRows();
  if (!$('#tab-repl').hidden) loadRepl();
}

for (const sel of document.querySelectorAll('select[name="type"]')) {
  sel.insertAdjacentHTML('beforeend', TYPES.map((t) => `<option>${t}</option>`).join(''));
}

refreshAll();
setInterval(() => { loadStatus(); loadEvents(); if (!$('#tab-repl').hidden) loadRepl(); }, 4000);
