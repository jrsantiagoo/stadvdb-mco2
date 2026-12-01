# Web app: UI plan

The same Express app runs on all three nodes. Only `NODE_ID` in `.env` differs.
Users never pick a node: the app routes every read and write itself.
That is the data transparency the report asks about.

## Fragmentation rule (proposed, confirm at kickoff)

| Node | Holds |
|---|---|
| Node 1 (central) | every row |
| Node 2 | `film_id % 2 = 1` (odd ids) |
| Node 3 | `film_id % 2 = 0` (even ids) |

Why film_id parity:
- **No row migration.** `film_id` is the primary key and never changes.
  Splitting on `rental_rate` or `rental_duration` would force an update to
  delete the row from one fragment and insert it into the other, which makes
  replication and recovery harder.
- **Balanced.** Odd and even ids split the table about 50/50.
- **Easy to route.** The app finds a row's node with a modulo, no lookup.

Cost: the split carries no business meaning. A range split such as
`film_id <= 500` works just as well if the team prefers it. The rule is in
`app/src/db/fragment.js` and nowhere else.

## Routing

| Operation | Node order (stops at the first reachable node) |
|---|---|
| Read one film | this node if it holds the row → central → fragment |
| List / search | central; if it is down, merge Node 2 + Node 3 |
| Reports | all three nodes in parallel (for the fragment check); breakdowns from central, or merged from Node 2 + Node 3 when it is down |
| Insert / update / delete | central (the primary copy) → fragment only if central is down; copied to the other node before commit (see "Replication and recovery") |

## Pages

| Page | Route | Status | Owner |
|---|---|---|---|
| Film list + search + paging | `GET /films` | done | M2 |
| Film detail | `GET /films/:id` | done | M2 |
| Add film | `GET /films/new`, `POST /films` | done | M2 |
| Edit film | `GET /films/:id/edit`, `POST /films/:id` | done | M2 |
| Delete film | `POST /films/:id/delete` | done | M2 |
| Node status (up/down, row counts, fragment check) | `GET /nodes`, `GET /nodes/status.json` | done | M2 |
| Reports: fragment check, breakdowns by rental rate and rental duration | `GET /reports`, `GET /reports/data.json` | done | M2 |
| Concurrency test script: every case × level × 3 runs, logs + Markdown summary | `npm run test:concurrency` | built, needs a real-DB run | M2 |
| Concurrency demo: Case 1–3 presets, isolation level picker or "compare all four", schedule table, anomaly checks | `GET /concurrency`, `POST /concurrency/run`, `POST /concurrency/run.json` | built, needs a real-DB run | M2 |
| Crash controls: take a node offline / bring it back, shared by all three apps | `/nodes` (buttons), `POST /nodes/:id/toggle`, `GET /nodes/sim-state.json` | done | M3 |
| Recovery: pending log entries per node, manual and automatic replay | `/nodes`, `POST /nodes/recover` | done | M3/M4 |

Every page shows which node rendered it (badge at the top right) and which node
supplied the data (footer). These two labels show replication and failover
during the demo.

## Replication and recovery

Code: `app/src/services/replication.js`, `app/src/services/crashSimulation.js`.

**Writes (primary copy).** Every write runs first on Node 1. While the write's
transaction still holds Node 1's row lock, the change is applied to the
fragment node in a second transaction; Node 1 commits, then the fragment
commits. Concurrent writes to the same film, from any node, therefore queue on
one lock and reach the fragment in the same order, so no update is lost and
both copies end the same (concurrency Case 3). Reads still go to the nearest
copy. If Node 1 is down, the write runs on the fragment instead.

**Failure.** If the other node can't take the change, a PENDING row goes into
`replication_log` inside the write's own transaction: a write never commits
without being either replicated or logged (recovery Cases 1 and 3).

**Recovery.** A pending entry is replayed by copying the film's *current* row
from the up-to-date copy (the fragment when Node 1 is catching up, otherwise
Node 1) while holding Node 1's row lock. A replay can't bring back old values,
and several missed writes to one film collapse into one copy (Cases 2 and 4).
Replay runs when a node is brought back online, from "Run Manual Recovery
Replay", and automatically every `RECOVERY_INTERVAL_MS` (default 5 s) in every app.

**Simulated crashes.** "Simulate Crash" on any app's Nodes page is passed on to
the other two apps, so the node looks down to all of them. Apps find each other
at `http://<NODEn_HOST>:<PORT>` unless `APPn_URL` is set. A restarting app asks
the others which nodes are down.

**Known limits (for the report).**
- Node 1 commits before the fragment. If the fragment's commit fails in that
  instant, the change is logged afterwards in a separate step (best effort).
  This isn't full two-phase commit.
- If both copies of a film take writes while cut off from each other (Node 1
  down, then the fragment down before recovery finishes), one side's writes win
  on recovery. There is no conflict merging.
- While Node 1 is down, writes keep working on the fragments, but lists and
  reports are built from Node 2 + Node 3.

## Interfaces for teammates

- **Writes:** `replicatedWrite(nodeId, fn)` in `replication.js` runs `fn(conn)`
  in a transaction, replicates the `{ op, filmId, film }` it returns and
  commits. Results: `[{ nodeId, ok, error?, logged?, logId? }]`.
- **Isolation level:** set `ISOLATION_LEVEL` in `.env`.
- **Node down detection:** `isConnectionError()` in `pools.js` decides whether
  to fail over to another node or report the error.

## Concurrency page

Each transaction starts at a node. Readers run on the nearest node holding the
film; writers run on Node 1 and copy their change to the fragment before
committing, exactly like the Films pages, so the page tests the real write path.

| Preset (film on Node 1 + fragment F) | T1 | T2 | T3 |
|---|---|---|---|
| Case 1: reads | read @ Node 1 | read @ F | read @ other fragment (runs on Node 1) |
| Case 2: write + reads | update +5 @ F | read @ F, 300 ms later | read @ Node 1, 300 ms later |
| Case 3: writes | update +5 @ Node 1 | update −3 @ F, 300 ms later | update +2 @ Node 1, 600 ms later |

"@ F" is where the transaction starts. Updates always execute on Node 1 (the
primary copy), so in Case 3 T2 waits for T1's lock even though it started on F.

What it detects:
- **dirty read:** a reader saw a writer's value before that writer committed
- **non-repeatable read:** two reads in one transaction differ
- **lost update:** the committed updates don't all show in the final stock
- **replicas disagree:** Node 1 and the fragment differ at the end
- **lock waits, deadlocks and lock wait timeouts**

"Reset" puts the film back to a fixed stock on both nodes before each run, so
runs are comparable. "Compare all four" always resets.

`LOCK_WAIT_TIMEOUT` (default 10 s) replaces MySQL's 50 s default, so a blocked
run fails visibly instead of hanging the page.

For test scripts:

```sh
curl -X POST http://<node>:3000/concurrency/run.json \
  -H 'content-type: application/json' \
  -d '{"case": 2, "filmId": 7, "isolationLevel": "ALL"}'
```

## Known gaps in the skeleton

- New ids come from `MAX(film_id) + 1` when the ID field is left blank. Two
  concurrent inserts can pick the same id; the second then fails with
  "already exists". Revisit for concurrency Case 3.
- No authentication: this is a course demo.
