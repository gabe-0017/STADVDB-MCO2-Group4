const mysql = require('mysql2/promise');
const { DB, DEFAULT_ISOLATION, ISOLATION_LEVELS } = require('./config');

const pool = mysql.createPool({
  ...DB,
  waitForConnections: true,
  connectionLimit: 20,
  decimalNumbers: true,
  dateStrings: true,
});

function pickIsolation(level) {
  const l = (level || DEFAULT_ISOLATION).toUpperCase().replace(/_/g, ' ');
  if (!ISOLATION_LEVELS.includes(l)) throw Object.assign(new Error(`Unknown isolation level: ${level}`), { status: 400 });
  return l;
}

/**
 * Run fn(conn) inside one transaction at the given isolation level.
 * Commits if fn returns, rolls back if it throws.
 */
async function withTransaction(isolation, fn) {
  const level = pickIsolation(isolation);
  const conn = await pool.getConnection();
  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${level}`); // applies to the next transaction only
    await conn.beginTransaction();
    const result = await fn(conn);
    await conn.commit();
    return result;
  } catch (err) {
    try { await conn.rollback(); } catch (_) { /* connection may be gone */ }
    throw err;
  } finally {
    conn.release();
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = { pool, withTransaction, pickIsolation, sleep };
