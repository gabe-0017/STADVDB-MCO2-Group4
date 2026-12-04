const { NODE_ID } = require('./config');

// Partition rule: by account_id
//   even account_id -> Node 2,  odd account_id -> Node 3,  Node 1 keeps every row.
// account_id is the partition key, so it can never be changed on an existing row.

/** Which fragment node (2 or 3) a row belongs to, from its account_id */
function fragmentOf(accountId) {
  return Number(accountId) % 2 === 0 ? 2 : 3;
}

/** Does this node store the row? Node 1 stores everything. */
function storesRow(accountId, nodeId = NODE_ID) {
  return nodeId === 1 || fragmentOf(accountId) === nodeId;
}

/**
 * Where a local write must be copied to:
 *   write on Node 1      -> the fragment node that owns the row (2 or 3)
 *   write on Node 2 or 3 -> Node 1
 */
function replicationTargets(accountId, nodeId = NODE_ID) {
  return nodeId === 1 ? [fragmentOf(accountId)] : [1];
}

/** SQL filter for a fragment, for counts and checksums */
function fragmentRange(fragment) {
  return { where: 'account_id % 2 = ?', params: [fragment === 2 ? 0 : 1] };
}

const RULE_TEXT = { 2: 'even account_id', 3: 'odd account_id' };

module.exports = { fragmentOf, storesRow, replicationTargets, fragmentRange, RULE_TEXT };
