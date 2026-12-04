# STADVDB MCO2: Distributed Database

Three nodes, each running MySQL 8 and the same Node.js web app.

| Node | Holds | Copies its writes to |
|---|---|---|
| Node 1 (central) | every row of `trans` | Node 2 or Node 3 (whichever owns the row) |
| Node 2 | rows with an even `account_id` | Node 1 |
| Node 3 | rows with an odd `account_id` | Node 1 |

The nodes talk to each other only through the app's HTTP API (`/api/replicate`), so the only
port each node needs open is the app port (80 by default). MySQL stays local to each node.

## Files

| Path | What it is |
|---|---|
| `sql/schema.sql` | Schema, identical on all 3 nodes |
| `server.js` | Web app and API |
| `src/repository.js` | Local reads and writes (write + outbox entry in one transaction) |
| `src/replication.js` | Sending queued writes, applying received ones (last-writer-wins), recovery |
| `src/partition.js` | The partition rule (even/odd `account_id`) |
| `scripts/setup-node.sh` | One-time setup of a container |
| `scripts/load-data.js` | Loads `data/trans.csv.gz`, keeping only the rows that node stores |
| `test/run-tests.js` | Test script for all 7 cases (plus the isolation-level workload) |

## Setting up a node (inside each container, as root)

```bash
git clone <repo-url> mco2 && cd mco2
bash scripts/setup-node.sh <1|2|3> "1=http://<ip1>:80,2=http://<ip2>:80,3=http://<ip3>:80" 80
node scripts/load-data.js data/trans.csv.gz
systemctl start mco2
```

## Running the tests (from any machine that can reach all 3 nodes)

```bash
NODE1=http://<ip1> NODE2=http://<ip2> NODE3=http://<ip3> node test/run-tests.js
```

Results go to `test/results/<timestamp>/` as `results.csv`, `summary.md` and `raw.json`.
Run a subset with `ONLY=C1,C2` or `ONLY=R1,R2,R3,R4`, and fewer isolation levels with
`LEVELS="READ COMMITTED"`.

## Simulating a failure

Each node's page has a **Simulate crash** button (or `POST /api/admin/online {"online":false}`).
While "crashed", the node refuses all requests and replication, so writes meant for it stay queued
on the other nodes. **Bring back online** makes it ask those nodes for everything it missed.
A real crash also works: `systemctl stop mco2` then `systemctl start mco2` (it catches up on startup).
