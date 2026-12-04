require('dotenv').config();

const ISOLATION_LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];

// PEERS lists all 3 nodes (this one included), e.g.
//   PEERS=1=http://10.2.0.11:3000,2=http://10.2.0.12:3000,3=http://10.2.0.13:3000
function parsePeers(text) {
  const peers = {};
  for (const part of (text || '').split(',').map((s) => s.trim()).filter(Boolean)) {
    const [id, url] = part.split('=');
    peers[Number(id)] = url.replace(/\/+$/, '');
  }
  return peers;
}

const NODE_ID = Number(process.env.NODE_ID);
if (![1, 2, 3].includes(NODE_ID)) {
  console.error('NODE_ID must be 1, 2 or 3 (set it in .env)');
  process.exit(1);
}

const isolation = (process.env.ISOLATION_LEVEL || 'READ COMMITTED').toUpperCase();
if (!ISOLATION_LEVELS.includes(isolation)) {
  console.error(`ISOLATION_LEVEL must be one of: ${ISOLATION_LEVELS.join(', ')}`);
  process.exit(1);
}

module.exports = {
  NODE_ID,
  PORT: Number(process.env.PORT) || 3000,
  PEERS: parsePeers(process.env.PEERS),
  SPLIT_YEAR: Number(process.env.SPLIT_YEAR) || 1997, // year < SPLIT_YEAR -> Node 2, otherwise Node 3
  DEFAULT_ISOLATION: isolation,
  ISOLATION_LEVELS,
  REPL_TIMEOUT_MS: Number(process.env.REPL_TIMEOUT_MS) || 3000,
  RETRY_INTERVAL_MS: Number(process.env.RETRY_INTERVAL_MS) || 5000,
  NEW_ID_BASE: 10000000, // ids of new rows: 10,000,000 + seq*10 + NODE_ID (never clash between nodes)
  DB: {
    host: process.env.DB_HOST || '127.0.0.1',
    port: Number(process.env.DB_PORT) || 3306,
    user: process.env.DB_USER || 'root',
    password: process.env.DB_PASSWORD || '',
    database: process.env.DB_NAME || 'mco2',
  },
};
