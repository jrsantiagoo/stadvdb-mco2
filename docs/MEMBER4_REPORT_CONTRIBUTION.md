# Member 4 Technical Report Contribution — Recovery, Fault Tolerance & Testing

**Project:** STADVDB MCO2 — 3-Node Distributed Film Database System  
**Role:** Member 4 (Recovery Architecture, Durable Logging Integration, Concurrency & Recovery Test Execution)  
**Cluster Under Test:**
- **Node 1 (Central — All Rows, 20,000 films):** `http://103.231.240.136:10175`
- **Node 2 (Fragment — Odd `film_id % 2 = 1`, 10,000 films):** `http://103.231.240.136:10176`
- **Node 3 (Fragment — Even `film_id % 2 = 0`, 10,000 films):** `http://103.231.240.136:10177`

---

## 1. Exercise 05 — Questions 3 & 4 Answers

### Question 3: How does the system handle update propagation across replicated nodes, and what recovery facilities ensure consistency when a node fails?

In a replicated distributed database, update propagation must balance **strong consistency** (preventing divergent replicas and lost updates) against **high availability** (allowing users to keep reading and writing when one node crashes). Our 3-node film database uses a **hybrid primary-copy eager replication with asynchronous log-based failover** strategy:

1. **Primary-Copy Eager Update Propagation (Normal Operation):**
   - Every film exists on exactly two nodes: the **Central Node (Node 1)** and its deterministic parity fragment (**Node 2** for odd `film_id`, **Node 3** for even `film_id`), enforced solely by `app/src/db/fragment.js`.
   - When all nodes are online, `writeOrder(filmId)` routes every `INSERT`, `UPDATE`, and `DELETE` to **Node 1 first** (`replicatedWrite` in `app/src/services/replication.js`).
   - While Node 1's transaction still holds the InnoDB row-level exclusive lock (`X-lock`) on `film_id`, `prepareReplication()` opens a second transaction on the target fragment node and executes an idempotent SQL change (`INSERT ... ON DUPLICATE KEY UPDATE` or `DELETE`).
   - Node 1 commits first, immediately followed by the fragment's commit. Because every concurrent writer to the same `film_id`—regardless of which web application node received the HTTP request—queues on Node 1's single row lock, updates arrive at the fragment in the exact same serialization order, preventing lost updates and replica divergence (verified across all 12 runs of Concurrency Case 3).

2. **Graceful Degradation & Failover (When a Node Is Down):**
   - **Central Node Down (Case 1):** `withFailover([1, fragment])` detects the unreachable central node via `isConnectionError()` (`ECONNREFUSED`, `ETIMEDOUT`, `PROTOCOL_CONNECTION_LOST`, etc.) and automatically falls back to executing the write directly on the surviving fragment node (Node 2 or Node 3).
   - **Fragment Node Down (Case 3):** The write executes normally on Node 1, while `prepareReplication()` catches the fragment connection error instead of aborting the user's transaction.
   - **Read & Report Continuity:** Single-row reads follow `accessOrder(filmId, localNode)` (local copy first, then central, then fragment). Full table listings (`listFilms`) and cross-node aggregate reports (`getReports`) automatically fall back to merging Node 2 + Node 3 when Node 1 is offline.

3. **Recovery Facilities Ensuring Eventual Consistency:**
   - **Transactional Outbox (`replication_log`):** Deployed homogeneously on Node 1, Node 2, and Node 3 (`db/schema.sql`), every failed replication attempt inserts a `PENDING` record **inside the same database transaction as the local write**. A write never commits without being either eagerly replicated or durably logged.
   - **Three Replay Triggers:**
     1. *Immediate on-recovery hook:* Bringing a node back online (`POST /nodes/:id/toggle` with `online: true`) invokes `bringOnline(nodeId)`, which atomically marks the node online and runs `replayNow(nodeId)` under a serialized replay mutex (`withReplayLock`).
     2. *Background health-check poller:* `startAutoReplay()` runs on every app node every `RECOVERY_INTERVAL_MS` (default `5000 ms`) to automatically catch and replay pending entries after real network or MySQL restarts.
     3. *Manual operator trigger:* `POST /nodes/recover` ("Run Manual Recovery Replay" on `/nodes`) lets operators trigger replay on demand.
   - **State-Based Idempotent Synchronization (`syncFilm`):** Rather than blindly replaying stale deltas, recovery locks Node 1's row `FOR UPDATE` (matching the live write lock order to prevent deadlocks), reads the authoritative current state from the surviving copy, applies it idempotently to the recovering node, and marks all collapsed log entries `APPLIED` with `applied_at = CURRENT_TIMESTAMP`.

---

### Question 4: Explain how log-based crash recovery works in our distributed database and how local DBMS logs interact with our distributed `replication_log`.

Crash recovery in our system operates at **two complementary layers**:

1. **Layer 1 — Local Node Crash Recovery (InnoDB ARIES-Style Write-Ahead Logging):**
   - All tables (`film` and `replication_log`) use MySQL's transactional **InnoDB** storage engine.
   - Every local transaction writes changes to InnoDB's **Redo Log** (for Durability) and **Undo Log** (for Atomicity and MVCC) before `COMMIT` succeeds (Write-Ahead Logging / WAL).
   - If a MySQL node crashes mid-transaction, InnoDB's local crash recovery automatically **redoes** committed transactions whose dirty pages had not yet flushed to disk and **undoes** uncommitted transactions upon restart.
   - Crucially, because our `INSERT INTO replication_log` executes inside the *same InnoDB transaction* as the `film` mutation, local WAL guarantees an **all-or-nothing invariant**: either both the local film update and its `PENDING` outbox entry survive a crash, or neither does. If the `replication_log` insert itself fails (e.g., disk/schema error), `prepareReplication()` throws and the entire write rolls back so no silent divergence can occur.

2. **Layer 2 — Distributed Node Recovery (`replication_log` Outbox Replay):**
   - Local InnoDB logs can only recover the node that executed the transaction; they have no knowledge of writes committed on *other* nodes while the crashed node was offline.
   - Our distributed `replication_log` bridges this gap by acting as a **persistent, ordered cross-node redo queue**:
     - During downtime, surviving nodes record every missed write as `status = 'PENDING'` with `origin_node`, `target_node`, `op`, `film_id`, JSON `payload`, `retry_count`, `error_msg`, and `created_at`.
     - When the downed node reconnects, `readPending(targetNode)` scans `replication_log` across all reachable nodes strictly in `ORDER BY log_id ASC`.
     - `groupPending()` coalesces multiple pending updates for the same `(film_id, target_node)` pair into a single synchronization pass while retaining every `log_id` so all entries are marked `APPLIED` once synced.
     - `syncFilm(filmId, targetNode)` executes an idempotent state-based replay (`INSERT ... ON DUPLICATE KEY UPDATE` if the row exists, or `DELETE FROM film WHERE film_id = ?` if deleted) while holding Node 1's row lock `FOR UPDATE`.
     - If replay fails because the target node is still unreachable or transiently errored, `recordRetry()` increments `retry_count` and updates `error_msg`, leaving the row `PENDING` for the next automatic poll cycle.
     - Because replay is **idempotent**, even if the recovering node crashes *again* right after applying the row but before the source node commits `UPDATE replication_log SET status = 'APPLIED'`, re-running replay on the next cycle safely converges to the exact same final row state without duplicating data or reverting newer writes.

---

## 2. Recovery Strategy & Design Write-Up

### 2.1 Distributed Transaction Log Schema (`replication_log`)

To maintain homogeneous logging across **Node 1, Node 2, and Node 3**, every node contains the `replication_log` table defined in [`db/schema.sql`](../db/schema.sql) (extended with `retry_count` via the idempotent migration [`db/migrations/001_add_retry_count.sql`](../db/migrations/001_add_retry_count.sql)):

| Column | Type | Purpose |
|---|---|---|
| `log_id` | `BIGINT AUTO_INCREMENT PRIMARY KEY` | Monotonic per-node sequence number for ordered `log_id ASC` replay |
| `origin_node` | `TINYINT NOT NULL` | Node (`1`, `2`, or `3`) that accepted and committed the local write |
| `target_node` | `TINYINT NOT NULL` | Node (`1`, `2`, or `3`) that missed the write due to outage |
| `op` | `VARCHAR(16) NOT NULL` | Mutation type: `insert`, `update`, or `delete` |
| `film_id` | `INT NOT NULL` | Primary key of the affected `film` row |
| `payload` | `JSON NULL` | Full JSON snapshot of the row (`film_id`, `title`, `stock`, `rental_rate`, `rental_duration`) or `NULL` for deletes |
| `status` | `VARCHAR(16) NOT NULL DEFAULT 'PENDING'` | Lifecycle state: `PENDING` (awaiting replay) $\rightarrow$ `APPLIED` (replayed & verified) |
| `retry_count` | `INT NOT NULL DEFAULT 0` | Number of failed replay attempts recorded by `recordRetry()` |
| `error_msg` | `VARCHAR(255) NULL` | Last error code/message (e.g., `ECONNREFUSED`, `ETIMEDOUT`) |
| `created_at` | `TIMESTAMP DEFAULT CURRENT_TIMESTAMP` | When the missed write was logged |
| `applied_at` | `TIMESTAMP NULL` | Timestamp when replay succeeded and status transitioned to `APPLIED` |

An index `idx_target_status (target_node, status, log_id)` ensures that recovery queries (`WHERE status = 'PENDING' AND target_node = ? ORDER BY log_id`) run in $O(\log n + k)$ time without scanning historical `APPLIED` entries.

### 2.2 Shielding Users from Node Failures (Continued Availability)

Users interact with the web application without knowing or selecting which physical node holds a row (**location and fragmentation transparency**):
- **Single-film reads (`GET /films/:id`):** Prefer the local node if it holds the row, failing over seamlessly to the surviving replica if unreachable.
- **Catalog lists & search (`GET /films`) and aggregate reports (`GET /reports`):** Read from Node 1 normally; if Node 1 crashes, the application automatically queries Node 2 and Node 3 in parallel and merges results by `film_id` (or aggregates weighted counts/sums).
- **Writes (`POST /films`, `POST /films/:id`, `POST /films/:id/delete`):** Route via `writeOrder(filmId) = [1, fragmentNodeFor(filmId)]`. If Node 1 is down, the write commits on the fragment node; if the fragment is down, the write commits on Node 1. In both cases, the user receives an immediate success response with an informational banner noting that the unavailable peer's update has been queued for automatic recovery.

### 2.3 How Replication + Recovery Restores Global Consistency

```mermaid
sequenceDiagram
    participant User
    participant App as App Node (Replication + Recovery)
    participant Surv as Surviving Node (e.g., Node 2 or Node 1)
    participant Down as Crashed Node (e.g., Node 1 or Node 3)

    Note over User,Down: Phase 1 — Failure Capture (Case #1 or Case #3)
    User->>App: UPDATE film SET stock = X
    App->>Surv: BEGIN + UPDATE film
    App-xDown: Attempt eager replication (ECONNREFUSED)
    App->>Surv: INSERT INTO replication_log (status='PENDING')
    App->>Surv: COMMIT (local write + PENDING log atomic)
    App-->>User: Success (shielded from crash; sync queued)

    Note over User,Down: Phase 2 — Node Recovery & Replay (Case #2 or Case #4)
    Down-->>App: Node comes back ONLINE (Toggle / Auto-Poller / Manual)
    App->>Surv: SELECT * FROM replication_log WHERE status='PENDING' ORDER BY log_id ASC
    App->>Down: syncFilm() — Lock Node 1 FOR UPDATE + Idempotent UPSERT/DELETE
    App->>Surv: UPDATE replication_log SET status='APPLIED', applied_at=NOW()
    Note over Surv,Down: All replicas converged & 3-node fragment check passes
```

### 2.4 Step-by-Step Lifecycle Across Cases 1–4

| Case | Scenario | Write Execution & Logging | Recovery & Consistency Guarantee |
|---|---|---|---|
| **Case #1** | Fragment $\rightarrow$ Central fails (**Node 1 offline**) | Client updates odd `film_id=1` via Node 2. `withFailover([1, 2])` skips offline Node 1, commits write on Node 2, and atomically inserts `PENDING` into Node 2's `replication_log` (`origin_node=2, target_node=1`). | User write succeeds immediately; Node 2 holds the authoritative new stock while Node 1 is offline. |
| **Case #2** | **Node 1 recovers** & catches up from Node 2/3 | `bringOnline(1)` (or `startAutoReplay()`) scans `PENDING` entries targeted at Node 1 across Nodes 2 and 3 in `log_id ASC` order. | `syncFilm(filmId, 1)` locks Node 1 and Node 2 `FOR UPDATE`, applies Node 2's current row to Node 1 via `INSERT ... ON DUPLICATE KEY UPDATE`, commits both, and marks `replication_log.status = 'APPLIED'`. |
| **Case #3** | Central $\rightarrow$ Fragment fails (**Node 3 offline**) | Client updates even `film_id=2` via Node 1. Node 1 executes the primary write; `prepareReplication()` catches Node 3's `ECONNREFUSED` and atomically inserts `PENDING` into Node 1's `replication_log` (`origin_node=1, target_node=3`). | User write succeeds immediately; Node 1 holds the authoritative new stock while Node 3 is offline. |
| **Case #4** | **Node 3 (or Node 2) recovers** & catches up from Node 1 | `bringOnline(3)` (or `startAutoReplay()`) scans `PENDING` entries targeted at Node 3 on Node 1 in `log_id ASC` order. | `syncFilm(filmId, 3)` locks Node 1 `FOR UPDATE`, applies Node 1's current row to Node 3 idempotently, commits both, and marks `replication_log.status = 'APPLIED'`. Global 3-node check (`Node 2 + Node 3 == Node 1`) passes. |

### 2.5 Design Trade-Offs & Known Limitations
- **Non-2PC Commit Window:** On normal writes, Node 1 commits immediately before the fragment commits. If the fragment crashes in that millisecond window, `logOutsideTransaction()` performs a best-effort fallback insert into `replication_log` on any reachable node. Full Two-Phase Commit (2PC) was intentionally omitted to avoid coordinator blocking during single-node outages.
- **Split-Brain Conflict Policy:** If Node 1 crashes, takes writes on a fragment, and the fragment then crashes before recovery completes while Node 1 concurrently accepts conflicting writes to the same `film_id`, state-based replay overwrites with the authoritative source copy (last-sync-wins) rather than performing multi-master conflict merging.

---

## 3. Formatted Test Results Tables

### 3.1 Verification Overview

| Test Suite | Script Reference | Raw Log File | Executions | Passed | Failed |
|---|---|---|---:|---:|---:|
| **Unit Tests (Offline Logic & Protocol)** | `app/test/*.test.js` (`npm test`) | CLI output | 45 | **45** | 0 |
| **Step 3: Concurrency Tests (Cases 1–3 × 4 Isolation Levels × 3 Runs)** | [`app/scripts/concurrency-tests.js`](../app/scripts/concurrency-tests.js) | [`test_logs/concurrency_runs.log`](../test_logs/concurrency_runs.log) | 36 | **36** | 0 |
| **Step 4: Global Failure & Recovery Tests (Cases 1–4 × 3 Runs)** | [`app/scripts/recovery-tests.js`](../app/scripts/recovery-tests.js) | [`test_logs/recovery_runs.log`](../test_logs/recovery_runs.log) | 12 | **12** | 0 |

**Post-Test 3-Node Cluster Consistency Check (`GET /reports/data.json`):**
- **Node 1 (Central):** `20,000` films, total stock `485,612`, `0` pending logs
- **Node 2 (Odd Fragment):** `10,000` films, total stock `244,434`, `0` misplaced rows
- **Node 3 (Even Fragment):** `10,000` films, total stock `241,178`, `0` misplaced rows
- **Fragment Check:** `filmsMatch = true` (`10,000 + 10,000 = 20,000`), `stockMatch = true` (`244,434 + 241,178 = 485,612`), `misplaced = 0`

---

### 3.2 Step 3 — Concurrency Test Results (Cases 1–3, All 4 Isolation Levels, 3 Runs Each)

**Execution Window:** `2026-12-01T07:52:14.183Z` – `2026-12-01T07:53:55.594Z` (UTC)  
**Test Setup:** Baseline stock reset to `10` on all holding replicas before each run and restored to original stock afterward; coordinator rotates across Node 1 (`:10175`), Node 2 (`:10176`), and Node 3 (`:10177`); alternating odd `film_id=1` (Node 1 + Node 2) and even `film_id=2` (Node 1 + Node 3); transaction hold time = `1500 ms`.

#### Summary by Case and Isolation Level

| Case | Description | Isolation Level | Runs Passed | Observed Concurrency Behavior / Anomalies (Count) |
|---|---|---|---:|---|
| **Case 1** | Concurrent reads (`T1@N1`, `T2@F`, `T3@other→N1`) | `READ UNCOMMITTED` | **3/3** | None — all readers read `10 → 10` |
| **Case 1** | Concurrent reads | `READ COMMITTED` | **3/3** | None — all readers read `10 → 10` |
| **Case 1** | Concurrent reads | `REPEATABLE READ` | **3/3** | None — all readers read `10 → 10` |
| **Case 1** | Concurrent reads | `SERIALIZABLE` | **3/3** | None — shared locks do not conflict (`10 → 10`) |
| **Case 2** | 1 write (`+5`) + 2 concurrent reads | `READ UNCOMMITTED` | **3/3** | `dirty-read` (3/3: T3 read `15` before T1 commit), `non-repeatable-read` (3/3: T2 read `10 → 15`) |
| **Case 2** | 1 write (`+5`) + 2 concurrent reads | `READ COMMITTED` | **3/3** | `non-repeatable-read` (3/3: T2 & T3 read `10 → 15` after T1 commit); zero dirty reads |
| **Case 2** | 1 write (`+5`) + 2 concurrent reads | `REPEATABLE READ` | **3/3** | None — InnoDB MVCC snapshot kept T2 & T3 at `10 → 10`; final replicas `15` |
| **Case 2** | 1 write (`+5`) + 2 concurrent reads | `SERIALIZABLE` | **3/3** | `blocked` (3/3: T3 waited ~`1508 ms` for T1's lock before reading `15 → 15`) |
| **Case 3** | 3 concurrent writes (`+5`, `-3`, `+2`) | `READ UNCOMMITTED` | **3/3** | `blocked` (3/3: T2 waited ~`1206 ms`, T3 waited ~`2413 ms` on Node 1 X-lock); zero lost updates (`14`) |
| **Case 3** | 3 concurrent writes (`+5`, `-3`, `+2`) | `READ COMMITTED` | **3/3** | `blocked` (3/3: T2 waited ~`1206 ms`, T3 waited ~`2413 ms` on Node 1 X-lock); zero lost updates (`14`) |
| **Case 3** | 3 concurrent writes (`+5`, `-3`, `+2`) | `REPEATABLE READ` | **3/3** | `blocked` (3/3: T2 waited ~`1206 ms`, T3 waited ~`2411 ms` on Node 1 X-lock); zero lost updates (`14`) |
| **Case 3** | 3 concurrent writes (`+5`, `-3`, `+2`) | `SERIALIZABLE` | **3/3** | `blocked` (3/3) + `failed` (3/3: T3 rolled back via `ER_LOCK_DEADLOCK` on S→X lock upgrade); T1+T2 committed (`12`) consistently on both replicas |

#### Complete 36-Run Execution Log Table (Step 3)

| # | Case | Isolation Level | Run | Film (Nodes) | Coord. | Initial Stock | Final Stock (N1 / N2 / N3) | Expected | Key Transaction Outcomes & Anomalies | Duration | Verdict |
|---:|---|---|---:|---|---|---|---|---:|---|---:|---|
| 1 | 1 | `READ UNCOMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1705 ms | **PASS** |
| 2 | 1 | `READ UNCOMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 10 / N/A / 10 | – | T1,T2,T3: `10→10` committed; none | 1706 ms | **PASS** |
| 3 | 1 | `READ UNCOMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1704 ms | **PASS** |
| 4 | 1 | `READ COMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1703 ms | **PASS** |
| 5 | 1 | `READ COMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 10 / N/A / 10 | – | T1,T2,T3: `10→10` committed; none | 1705 ms | **PASS** |
| 6 | 1 | `READ COMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1705 ms | **PASS** |
| 7 | 1 | `REPEATABLE READ` | 1/3 | 1 (N1, N2) | N1 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1703 ms | **PASS** |
| 8 | 1 | `REPEATABLE READ` | 2/3 | 2 (N1, N3) | N2 | 10 | 10 / N/A / 10 | – | T1,T2,T3: `10→10` committed; none | 1705 ms | **PASS** |
| 9 | 1 | `REPEATABLE READ` | 3/3 | 1 (N1, N2) | N3 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1704 ms | **PASS** |
| 10 | 1 | `SERIALIZABLE` | 1/3 | 1 (N1, N2) | N1 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1703 ms | **PASS** |
| 11 | 1 | `SERIALIZABLE` | 2/3 | 2 (N1, N3) | N2 | 10 | 10 / N/A / 10 | – | T1,T2,T3: `10→10` committed; none | 1706 ms | **PASS** |
| 12 | 1 | `SERIALIZABLE` | 3/3 | 1 (N1, N2) | N3 | 10 | 10 / 10 / N/A | – | T1,T2,T3: `10→10` committed; none | 1705 ms | **PASS** |
| 13 | 2 | `READ UNCOMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 15 / 15 / N/A | 15 | T2 `10→15` (non-repeatable), T3 `15→15` (dirty read) | 1807 ms | **PASS** |
| 14 | 2 | `READ UNCOMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 15 / N/A / 15 | 15 | T2 `10→15` (non-repeatable), T3 `15→15` (dirty read) | 1805 ms | **PASS** |
| 15 | 2 | `READ UNCOMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 15 / 15 / N/A | 15 | T2 `10→15` (non-repeatable), T3 `15→15` (dirty read) | 1805 ms | **PASS** |
| 16 | 2 | `READ COMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 15 / 15 / N/A | 15 | T2,T3 `10→15` (non-repeatable read; no dirty read) | 1806 ms | **PASS** |
| 17 | 2 | `READ COMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 15 / N/A / 15 | 15 | T2,T3 `10→15` (non-repeatable read; no dirty read) | 1805 ms | **PASS** |
| 18 | 2 | `READ COMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 15 / 15 / N/A | 15 | T2,T3 `10→15` (non-repeatable read; no dirty read) | 1804 ms | **PASS** |
| 19 | 2 | `REPEATABLE READ` | 1/3 | 1 (N1, N2) | N1 | 10 | 15 / 15 / N/A | 15 | T2,T3 `10→10` (MVCC snapshot; no anomalies) | 1805 ms | **PASS** |
| 20 | 2 | `REPEATABLE READ` | 2/3 | 2 (N1, N3) | N2 | 10 | 15 / N/A / 15 | 15 | T2,T3 `10→10` (MVCC snapshot; no anomalies) | 1807 ms | **PASS** |
| 21 | 2 | `REPEATABLE READ` | 3/3 | 1 (N1, N2) | N3 | 10 | 15 / 15 / N/A | 15 | T2,T3 `10→10` (MVCC snapshot; no anomalies) | 1805 ms | **PASS** |
| 22 | 2 | `SERIALIZABLE` | 1/3 | 1 (N1, N2) | N1 | 10 | 15 / 15 / N/A | 15 | T2 `10→10`; T3 blocked `1508 ms` then `15→15` | 3313 ms | **PASS** |
| 23 | 2 | `SERIALIZABLE` | 2/3 | 2 (N1, N3) | N2 | 10 | 15 / N/A / 15 | 15 | T2 `10→10`; T3 blocked `1510 ms` then `15→15` | 3315 ms | **PASS** |
| 24 | 2 | `SERIALIZABLE` | 3/3 | 1 (N1, N2) | N3 | 10 | 15 / 15 / N/A | 15 | T2 `10→10`; T3 blocked `1506 ms` then `15→15` | 3311 ms | **PASS** |
| 25 | 3 | `READ UNCOMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait), T3(+2, wait) all committed | 4536 ms | **PASS** |
| 26 | 3 | `READ UNCOMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 14 / N/A / 14 | 14 | T1(+5), T2(-3, wait `1206ms`), T3(+2, wait `2413ms`) | 4526 ms | **PASS** |
| 27 | 3 | `READ UNCOMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait `1206ms`), T3(+2, wait `2413ms`) | 4526 ms | **PASS** |
| 28 | 3 | `READ COMMITTED` | 1/3 | 1 (N1, N2) | N1 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait `1205ms`), T3(+2, wait `2414ms`) | 4524 ms | **PASS** |
| 29 | 3 | `READ COMMITTED` | 2/3 | 2 (N1, N3) | N2 | 10 | 14 / N/A / 14 | 14 | T1(+5), T2(-3, wait `1206ms`), T3(+2, wait `2411ms`) | 4524 ms | **PASS** |
| 30 | 3 | `READ COMMITTED` | 3/3 | 1 (N1, N2) | N3 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait `1207ms`), T3(+2, wait `2414ms`) | 4526 ms | **PASS** |
| 31 | 3 | `REPEATABLE READ` | 1/3 | 1 (N1, N2) | N1 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait `1207ms`), T3(+2, wait `2413ms`) | 4526 ms | **PASS** |
| 32 | 3 | `REPEATABLE READ` | 2/3 | 2 (N1, N3) | N2 | 10 | 14 / N/A / 14 | 14 | T1(+5), T2(-3, wait `1205ms`), T3(+2, wait `2410ms`) | 4524 ms | **PASS** |
| 33 | 3 | `REPEATABLE READ` | 3/3 | 1 (N1, N2) | N3 | 10 | 14 / 14 / N/A | 14 | T1(+5), T2(-3, wait `1206ms`), T3(+2, wait `2411ms`) | 4525 ms | **PASS** |
| 34 | 3 | `SERIALIZABLE` | 1/3 | 1 (N1, N2) | N1 | 10 | 12 / 12 / N/A | 12 | T1(+5) & T2(-3) committed; T3 `ER_LOCK_DEADLOCK` | 3018 ms | **PASS** |
| 35 | 3 | `SERIALIZABLE` | 2/3 | 2 (N1, N3) | N2 | 10 | 12 / N/A / 12 | 12 | T1(+5) & T2(-3) committed; T3 `ER_LOCK_DEADLOCK` | 3022 ms | **PASS** |
| 36 | 3 | `SERIALIZABLE` | 3/3 | 1 (N1, N2) | N3 | 10 | 12 / 12 / N/A | 12 | T1(+5) & T2(-3) committed; T3 `ER_LOCK_DEADLOCK` | 3024 ms | **PASS** |

---

### 3.3 Step 4 — Global Failure & Recovery Test Results (Cases 1–4, 3 Runs Each)

**Execution Window:** `2026-12-01T07:51:50.147Z` – `2026-12-01T07:51:56.903Z` (UTC)  
**Test Setup:** Before each run, all 3 nodes are verified online and baseline stock (`stock=7`) is captured for `film_id=1` (odd $\rightarrow$ Node 1 + Node 2) and `film_id=2` (even $\rightarrow$ Node 1 + Node 3). Each run mutates stock to `7 + run` (`8`, `9`, `10`), verifies local write continuity, `replication_log` `PENDING` $\rightarrow$ `APPLIED` transitions, direct per-node reads (`servedBy`), and 3-node cluster consistency (`GET /reports/data.json`), then restores both films to baseline.

#### Summary by Recovery Case

| Case | Scenario | Runs Passed | Verification Criteria |
|---|---|---:|---|
| **Case 1** | Fragment $\rightarrow$ Central write fails (Node 1 offline; write odd `film_id=1` on Node 2) | **3/3** | Local write committed on Node 2; Node 1 confirmed offline; `PENDING` log inserted in Node 2's `replication_log` (`origin=2 → target=1`, `ECONNREFUSED`). |
| **Case 2** | Central Node 1 recovers and replays missed write from Node 2 | **3/3** | `bringOnline(1)` replayed `log_id` (`PENDING → APPLIED`); 0 remaining pending logs; direct reads confirm `Node 1 == Node 2 == expected`; 3-node `filmsMatch & stockMatch` PASS. |
| **Case 3** | Central $\rightarrow$ Fragment write fails (Node 3 offline; write even `film_id=2` on Node 1) | **3/3** | Local write committed on Node 1; Node 3 confirmed offline; `PENDING` log inserted in Node 1's `replication_log` (`origin=1 → target=3`, `ECONNREFUSED`). |
| **Case 4** | Fragment Node 3 recovers and replays missed write from Node 1 | **3/3** | `bringOnline(3)` replayed `log_id` (`PENDING → APPLIED`); 0 remaining pending logs; direct reads confirm `Node 1 == Node 3 == expected`; 3-node `filmsMatch & stockMatch` PASS. |

#### Complete 12-Run Execution Log Table (Step 4)

| # | Case | Run | Film | Start (UTC) | Initial 3-Node State (N1 / N2 / N3) | `replication_log` Status Transition | Final 3-Node State (N1 / N2 / N3) | 3-Node Check | Time | Verdict |
|---:|---|---:|---:|---|---|---|---|---|---:|---|
| 1 | **Case 1** | 1/3 | 1 | `07:51:50.466Z` | `7` / `7` / N/A | Inserted `PENDING` (`log_id=4`, N2→N1, `ECONNREFUSED`) | `OFFLINE` / `8` / N/A | – (N1 down) | 361 ms | **PASS** |
| 2 | **Case 2** | 1/3 | 1 | `07:51:50.827Z` | `OFFLINE` / `8` / N/A | `PENDING (log_id=4)` $\rightarrow$ `APPLIED`; 0 pending | `8` / `8` / N/A | MATCH (`20k=10k+10k`) | 1862 ms | **PASS** |
| 3 | **Case 3** | 1/3 | 2 | `07:51:52.689Z` | `7` / N/A / `7` | Inserted `PENDING` (`log_id=4`, N1→N3, `ECONNREFUSED`) | `8` / N/A / `OFFLINE` | – (N3 down) | 303 ms | **PASS** |
| 4 | **Case 4** | 1/3 | 2 | `07:51:52.992Z` | `8` / N/A / `OFFLINE` | `PENDING (log_id=4)` $\rightarrow$ `APPLIED`; 0 pending | `8` / N/A / `8` | MATCH (`20k=10k+10k`) | 316 ms | **PASS** |
| 5 | **Case 1** | 2/3 | 1 | `07:51:53.922Z` | `7` / `7` / N/A | Inserted `PENDING` (`log_id=5`, N2→N1, `ECONNREFUSED`) | `OFFLINE` / `9` / N/A | – (N1 down) | 241 ms | **PASS** |
| 6 | **Case 2** | 2/3 | 1 | `07:51:54.163Z` | `OFFLINE` / `9` / N/A | `PENDING (log_id=5)` $\rightarrow$ `APPLIED`; 0 pending | `9` / `9` / N/A | MATCH (`20k=10k+10k`) | 300 ms | **PASS** |
| 7 | **Case 3** | 2/3 | 2 | `07:51:54.463Z` | `7` / N/A / `7` | Inserted `PENDING` (`log_id=5`, N1→N3, `ECONNREFUSED`) | `9` / N/A / `OFFLINE` | – (N3 down) | 274 ms | **PASS** |
| 8 | **Case 4** | 2/3 | 2 | `07:51:54.737Z` | `9` / N/A / `OFFLINE` | `PENDING (log_id=5)` $\rightarrow$ `APPLIED`; 0 pending | `9` / N/A / `9` | MATCH (`20k=10k+10k`) | 334 ms | **PASS** |
| 9 | **Case 1** | 3/3 | 1 | `07:51:55.505Z` | `7` / `7` / N/A | Inserted `PENDING` (`log_id=6`, N2→N1, `ECONNREFUSED`) | `OFFLINE` / `10` / N/A | – (N1 down) | 307 ms | **PASS** |
| 10 | **Case 2** | 3/3 | 1 | `07:51:55.812Z` | `OFFLINE` / `10` / N/A | `PENDING (log_id=6)` $\rightarrow$ `APPLIED`; 0 pending | `10` / `10` / N/A | MATCH (`20k=10k+10k`) | 288 ms | **PASS** |
| 11 | **Case 3** | 3/3 | 2 | `07:51:56.100Z` | `7` / N/A / `7` | Inserted `PENDING` (`log_id=6`, N1→N3, `ECONNREFUSED`) | `10` / N/A / `OFFLINE` | – (N3 down) | 264 ms | **PASS** |
| 12 | **Case 4** | 3/3 | 2 | `07:51:56.364Z` | `10` / N/A / `OFFLINE` | `PENDING (log_id=6)` $\rightarrow$ `APPLIED`; 0 pending | `10` / N/A / `10` | MATCH (`20k=10k+10k`) | 320 ms | **PASS** |

---

## 4. Appendix References (Scripts & Raw Evidence Logs)

- **Database Schema & Migration:**
  - [`db/schema.sql`](../db/schema.sql) — `film` and `replication_log` schema deployed identically on Nodes 1, 2, and 3
  - [`db/migrations/001_add_retry_count.sql`](../db/migrations/001_add_retry_count.sql) — Idempotent migration adding `retry_count` to existing nodes
- **Core Replication & Recovery Implementation:**
  - [`app/src/services/replication.js`](../app/src/services/replication.js) — `replicatedWrite`, `prepareReplication`, `syncFilm`, `replayPendingLogs`, `bringOnline`, `startAutoReplay`, `recordRetry`, `getPendingLogs`, `getRecentLogs`
  - [`app/src/routes/nodes.js`](../app/src/routes/nodes.js) — `/nodes`, `/nodes/:id/toggle`, `/nodes/recover`, `/nodes/status.json`, `/nodes/sim-state.json`
- **Automated Test Scripts:**
  - [`app/scripts/concurrency-tests.js`](../app/scripts/concurrency-tests.js) (`npm run test:concurrency`)
  - [`app/scripts/recovery-tests.js`](../app/scripts/recovery-tests.js) (`npm run test:recovery`)
  - [`app/test/replication.test.js`](../app/test/replication.test.js) & [`app/test/recovery-script.test.js`](../app/test/recovery-script.test.js) (`npm test`)
- **Timestamped Raw Logs & Summaries:**
  - [`test_logs/concurrency_runs.log`](../test_logs/concurrency_runs.log) (full 36-run Step 3 structured log)
  - [`test_logs/concurrency-2026-12-01T07-52-14.jsonl`](../test_logs/concurrency-2026-12-01T07-52-14.jsonl) & [`test_logs/concurrency-2026-12-01T07-52-14.md`](../test_logs/concurrency-2026-12-01T07-52-14.md)
  - [`test_logs/recovery_runs.log`](../test_logs/recovery_runs.log) (full 12-run Step 4 structured log)
  - [`test_logs/recovery-2026-12-01T07-51-50.jsonl`](../test_logs/recovery-2026-12-01T07-51-50.jsonl) & [`test_logs/recovery-2026-12-01T07-51-50.md`](../test_logs/recovery-2026-12-01T07-51-50.md)
