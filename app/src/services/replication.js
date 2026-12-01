// Replication and recovery (primary copy with a durable replication log).
//
// WRITE PATH
//   Every write runs first on Node 1, the primary copy (see writeOrder in
//   db/fragment.js). While the write's transaction still holds Node 1's row
//   lock, the change is applied to the fragment node in a second transaction.
//   Node 1 commits, then the fragment commits. Concurrent writes to the same
//   film therefore queue on one lock and reach the fragment in the same order,
//   so no update is lost and both copies end the same.
//   If Node 1 is down, the write runs on the fragment instead and is logged
//   for Node 1 (Recovery Cases 1–2).
//
// FAILURE
//   If the other node can't take the change, a PENDING row is written to
//   replication_log inside the write's own transaction. A write is never
//   committed without either being replicated or being logged.
//
// RECOVERY
//   A pending entry is replayed by copying the film's CURRENT row from the
//   up-to-date copy to the node that missed it, while holding Node 1's row
//   lock. A replay can't bring back old values, and several missed writes to
//   one film collapse into one copy. Replay runs when a node is brought back
//   online, from the "Run recovery" button, and automatically every few
//   seconds (startAutoReplay).

const config = require('../config');
const { getPool, setNodeOnline, isConnectionError, isSimulatedDown } = require('../db/pools');
const { CENTRAL, nodesHolding, fragmentNodeFor } = require('../db/fragment');

const COLUMNS = 'film_id, title, stock, rental_rate, rental_duration';

// Writes one change to a node. Safe to repeat: insert-or-update, delete-if-there.
async function applyChange(conn, { op, filmId, film }) {
  if (op === 'insert' || op === 'update') {
    await conn.execute(
      `INSERT INTO film (${COLUMNS})
       VALUES (?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE title = VALUES(title), stock = VALUES(stock),
         rental_rate = VALUES(rental_rate), rental_duration = VALUES(rental_duration)`,
      [filmId, film.title, film.stock, film.rental_rate, film.rental_duration],
    );
  } else if (op === 'delete') {
    await conn.execute('DELETE FROM film WHERE film_id = ?', [filmId]);
  } else {
    throw new Error(`Unknown replication op: ${op}`);
  }
}

// Makes a node's copy equal to row (or removes it when row is null).
function applyRow(conn, filmId, row) {
  return applyChange(conn, row ? { op: 'update', filmId, film: row } : { op: 'delete', filmId });
}

async function insertLog(conn, change, targetNode, error) {
  const [res] = await conn.execute(
    `INSERT INTO replication_log (origin_node, target_node, op, film_id, payload, status, error_msg)
     VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`,
    [change.origin, targetNode, change.op, change.filmId, change.film ? JSON.stringify(change.film) : null, String(error).slice(0, 255)],
  );
  return res.insertId;
}

// Fallback for the rare case where the origin already committed and only then
// a target failed: log on any reachable node other than the target.
async function logOutsideTransaction(change, targetNode, error) {
  for (const logNode of [...new Set([change.origin, config.nodeId, 1, 2, 3])]) {
    if (logNode === targetNode) continue;
    try {
      const logId = await insertLog(getPool(logNode), change, targetNode, error);
      return { logged: true, logNode, logId };
    } catch {
      // try the next node
    }
  }
  return { logged: false };
}

async function closeQuietly(conn, rollback) {
  if (!conn) return;
  if (rollback) {
    try {
      await conn.rollback();
    } catch {
      // connection may be gone
    }
  }
  conn.release();
}

// ---------- write path ----------

// Call inside the write's transaction, after the write and before COMMIT.
// Applies the change to every other node holding the film, each in its own
// open transaction. A node that can't take it gets a PENDING log entry written
// through originConn, i.e. in the same transaction as the write; if even that
// fails, this throws and the caller must roll the write back.
// Returns a handle: commit() after the origin commits, abort() if it doesn't.
async function prepareReplication(originConn, change) {
  const targets = nodesHolding(change.filmId).filter((n) => n !== change.origin);
  const open = [];
  const results = [];
  for (const nodeId of targets) {
    let conn;
    try {
      conn = await getPool(nodeId).getConnection();
      await conn.beginTransaction();
      await applyChange(conn, change);
      open.push({ nodeId, conn });
    } catch (err) {
      await closeQuietly(conn, true);
      const error = err.code || err.message;
      const logId = await insertLog(originConn, change, nodeId, error);
      results.push({ nodeId, ok: false, error, logged: true, logNode: change.origin, logId });
    }
  }
  let finished = false;
  return {
    results,
    async commit() {
      if (finished) return results;
      finished = true;
      for (const { nodeId, conn } of open) {
        try {
          await conn.commit();
          results.push({ nodeId, ok: true });
          conn.release();
        } catch (err) {
          await closeQuietly(conn, true);
          const error = err.code || err.message;
          results.push({ nodeId, ok: false, error, late: true, ...(await logOutsideTransaction(change, nodeId, error)) });
        }
      }
      return results;
    },
    async abort() {
      if (finished) return;
      finished = true;
      for (const { conn } of open) await closeQuietly(conn, true);
    },
  };
}

// Runs fn(conn) in a transaction on nodeId, replicates the change it returns
// ({ op, filmId, film }) and commits. Returns { nodeId, change, replication }.
async function replicatedWrite(nodeId, fn, isolationLevel = config.isolationLevel) {
  if (!config.ISOLATION_LEVELS.includes(isolationLevel)) throw new Error(`Unknown isolation level: ${isolationLevel}`);
  const conn = await getPool(nodeId).getConnection();
  let handle;
  let change;
  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    await conn.beginTransaction();
    change = { ...(await fn(conn)), origin: nodeId };
    handle = await prepareReplication(conn, change);
    await conn.commit();
  } catch (err) {
    if (handle) await handle.abort();
    await closeQuietly(conn, true);
    throw err;
  }
  conn.release();
  return { nodeId, change, replication: await handle.commit() };
}

// ---------- recovery ----------

// One replay at a time per app, so the button, the timer and "bring online"
// never interleave.
let replayChain = Promise.resolve();
function withReplayLock(fn) {
  const run = replayChain.then(() => fn());
  replayChain = run.catch(() => {});
  return run;
}

async function readPending(targetNode) {
  const entries = [];
  for (const storedOn of [1, 2, 3]) {
    try {
      const sql = targetNode
        ? `SELECT * FROM replication_log WHERE status = 'PENDING' AND target_node = ? ORDER BY log_id`
        : `SELECT * FROM replication_log WHERE status = 'PENDING' ORDER BY log_id`;
      const [rows] = await getPool(storedOn).query(sql, targetNode ? [Number(targetNode)] : []);
      entries.push(...rows.map((r) => ({ ...r, storedOn })));
    } catch {
      // that node is down; its entries wait for the next replay
    }
  }
  return entries;
}

// One sync per (film, target), however many entries are pending for it.
function groupPending(entries) {
  const groups = new Map();
  for (const e of entries) {
    const key = `${e.film_id}:${e.target_node}`;
    if (!groups.has(key)) groups.set(key, { filmId: Number(e.film_id), targetNode: Number(e.target_node), entries: [] });
    groups.get(key).entries.push(e);
  }
  return [...groups.values()];
}

// Copies the film's current row to targetNode from the up-to-date copy:
// the fragment when Node 1 is the one catching up, otherwise Node 1.
// Node 1's row is locked first, the same lock order as live writes, so a
// replay and a write to the same film can't overlap or deadlock.
async function syncFilm(filmId, targetNode) {
  let central;
  let other;
  try {
    central = await getPool(CENTRAL).getConnection();
    await central.beginTransaction();
    const [centralRows] = await central.execute(`SELECT ${COLUMNS} FROM film WHERE film_id = ? FOR UPDATE`, [filmId]);

    const fragment = fragmentNodeFor(filmId);
    other = await getPool(targetNode === CENTRAL ? fragment : targetNode).getConnection();
    await other.beginTransaction();

    let row;
    let from;
    if (targetNode === CENTRAL) {
      const [fragRows] = await other.execute(`SELECT ${COLUMNS} FROM film WHERE film_id = ? FOR UPDATE`, [filmId]);
      row = fragRows[0] || null;
      from = fragment;
      await applyRow(central, filmId, row);
    } else {
      row = centralRows[0] || null;
      from = CENTRAL;
      await applyRow(other, filmId, row);
    }
    await other.commit();
    await central.commit();
    central.release();
    other.release();
    return { from, stock: row ? row.stock : null };
  } catch (err) {
    await closeQuietly(other, true);
    await closeQuietly(central, true);
    throw err;
  }
}

async function recordRetry(storedOn, logId, error, executor = null) {
  const msg = String(error).slice(0, 255);
  let db;
  try {
    // Inside the try: if the node holding the entry went down, the replay
    // carries on with the other entries instead of stopping.
    db = executor || getPool(storedOn);
    await db.execute(
      `UPDATE replication_log SET retry_count = retry_count + 1, error_msg = ? WHERE log_id = ?`,
      [msg, logId],
    );
  } catch (err) {
    if (db && err.code === 'ER_BAD_FIELD_ERROR') {
      try {
        await db.execute(`UPDATE replication_log SET error_msg = ? WHERE log_id = ?`, [msg, logId]);
      } catch {
        // Ignore if the log node became unreachable
      }
    }
  }
}

async function replayNow(targetNode = null) {
  const replayed = [];
  for (const group of groupPending(await readPending(targetNode))) {
    // A sync needs Node 1 and the film's fragment. If either is crashed on
    // purpose, don't try: it would only fail and inflate retry_count (all three
    // apps retry every few seconds). It is synced once the node is back.
    const down = [CENTRAL, fragmentNodeFor(group.filmId)].filter(isSimulatedDown);
    if (down.length) {
      for (const e of group.entries) {
        replayed.push({ sourceNode: e.storedOn, logId: e.log_id, targetNode: group.targetNode, filmId: group.filmId, ok: false, skipped: true, error: `Node ${down.join(' and ')} is down` });
      }
      continue;
    }
    let synced;
    try {
      synced = await syncFilm(group.filmId, group.targetNode);
    } catch (err) {
      const error = err.code || err.message;
      for (const e of group.entries) {
        await recordRetry(e.storedOn, e.log_id, error);
        replayed.push({ sourceNode: e.storedOn, logId: e.log_id, targetNode: group.targetNode, filmId: group.filmId, ok: false, error });
      }
      continue;
    }
    for (const e of group.entries) {
      try {
        await getPool(e.storedOn).execute(
          `UPDATE replication_log SET status = 'APPLIED', applied_at = CURRENT_TIMESTAMP WHERE log_id = ?`,
          [e.log_id],
        );
      } catch {
        // Stays PENDING and is synced again later, which is harmless.
      }
      replayed.push({ sourceNode: e.storedOn, logId: e.log_id, targetNode: group.targetNode, filmId: group.filmId, copiedFrom: synced.from, stock: synced.stock, ok: true });
    }
  }
  return replayed;
}

function replayPendingLogs(targetNode = null) {
  return withReplayLock(() => replayNow(targetNode));
}

// Marks a node online and replays what it missed, with nothing in between.
function bringOnline(nodeId) {
  return withReplayLock(() => {
    setNodeOnline(nodeId, true);
    return replayNow(nodeId);
  });
}

// Retries pending replication every intervalMs. Quiet unless something is applied.
function startAutoReplay(intervalMs = config.recoveryIntervalMs) {
  if (!intervalMs) return null;
  const timer = setInterval(async () => {
    try {
      const replayed = await replayPendingLogs();
      const applied = replayed.filter((r) => r.ok);
      if (applied.length) {
        console.log(`Auto-recovery: applied ${applied.length} pending change(s): ${applied.map((r) => `film ${r.filmId} → Node ${r.targetNode}`).join(', ')}`);
      }
    } catch (err) {
      if (!isConnectionError(err)) console.error('Auto-recovery failed:', err.message);
    }
  }, intervalMs);
  timer.unref();
  return timer;
}

async function getPendingLogs() {
  const all = [];
  for (const nodeId of [1, 2, 3]) {
    try {
      const [rows] = await getPool(nodeId).query(
        `SELECT ${nodeId} AS stored_on, l.*
         FROM replication_log l WHERE status = 'PENDING' ORDER BY log_id ASC`,
      );
      all.push(...rows);
    } catch {
      // Skip offline node
    }
  }
  return all;
}

async function getRecentLogs(limit = 20) {
  const safeLimit = Math.max(1, Math.min(100, Number.parseInt(limit, 10) || 20));
  const all = [];
  for (const nodeId of [1, 2, 3]) {
    try {
      const [rows] = await getPool(nodeId).query(
        `SELECT ${nodeId} AS stored_on, l.*
         FROM replication_log l ORDER BY log_id DESC LIMIT ?`,
        [safeLimit],
      );
      all.push(...rows);
    } catch {
      // Skip offline node
    }
  }
  return all
    .sort((a, b) => new Date(b.created_at) - new Date(a.created_at) || Number(b.log_id) - Number(a.log_id))
    .slice(0, safeLimit);
}

module.exports = {
  applyChange,
  prepareReplication,
  replicatedWrite,
  replayPendingLogs,
  bringOnline,
  startAutoReplay,
  getPendingLogs,
  getRecentLogs,
  recordRetry,
  groupPending,
};
