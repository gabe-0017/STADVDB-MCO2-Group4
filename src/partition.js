const { NODE_ID, SPLIT_YEAR } = require('./config');

/** Which fragment node (2 or 3) a row belongs to, from its trans_date */
function fragmentOf(transDate) {
  const year = Number(String(transDate).slice(0, 4));
  return year < SPLIT_YEAR ? 2 : 3;
}

/** Does this node store the row? Node 1 stores everything. */
function storesRow(transDate, nodeId = NODE_ID) {
  return nodeId === 1 || fragmentOf(transDate) === nodeId;
}

/**
 * Where a local write must be copied to:
 *   write on Node 1      -> the fragment node that owns the row (2 or 3)
 *   write on Node 2 or 3 -> Node 1
 */
function replicationTargets(transDate, nodeId = NODE_ID) {
  return nodeId === 1 ? [fragmentOf(transDate)] : [1];
}

/** SQL date range of a fragment, for counts and checksums */
function fragmentRange(fragment) {
  return fragment === 2
    ? { where: 'trans_date < ?', params: [`${SPLIT_YEAR}-01-01`] }
    : { where: 'trans_date >= ?', params: [`${SPLIT_YEAR}-01-01`] };
}

module.exports = { fragmentOf, storesRow, replicationTargets, fragmentRange };
