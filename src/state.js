/**
 * In-memory node state: the simulated online/offline switch and a short event log for the UI.
 * "Offline" makes this node behave as if it crashed: it refuses client requests and
 * incoming replication, and stops sending its own queued writes.
 */
const events = [];
let online = true;

function log(type, message, data) {
  const e = { at: new Date().toISOString(), type, message, ...(data ? { data } : {}) };
  events.unshift(e);
  if (events.length > 300) events.pop();
  console.log(`[${e.at}] ${type}: ${message}`);
  return e;
}

module.exports = {
  isOnline: () => online,
  setOnline: (v) => { online = !!v; },
  log,
  events: () => events,
};
