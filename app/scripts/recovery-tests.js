#!/usr/bin/env node
// Recovery test script for MCO2 Step 4 (Cases 1–4).
//
// Usage:
//   node scripts/recovery-tests.js --apps http://103.231.240.136:10175,http://103.231.240.136:10176,http://103.231.240.136:10177
//
// Options:
//   --apps    comma-separated Node 1, 2, 3 URLs (default http://localhost:3000)
//   --cases   which cases to run: 1,2,3,4,5     (default 1,2,3,4,5)
//             Case 5 runs concurrent writes from all three apps while Node 3
//             is down and while it is being brought back.
//   --runs    repetitions per case              (default 3)
//   --out     folder for logs                   (default test-logs)
//   --log     path for detailed text log file   (optional)

const fs = require('fs');
const path = require('path');

const CASE_NAMES = {
  1: 'Fragment -> Central write fails (Node 1 offline)',
  2: 'Central Node 1 recovers and replays missed write',
  3: 'Central -> Fragment write fails (Node 3 offline)',
  4: 'Fragment Node 3 recovers and replays missed write',
  5: 'Concurrent writes from all apps during Node 3 failure and recovery',
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function localAppUrl() {
  const env = {};
  require('dotenv').config({ path: path.join(__dirname, '..', '.env'), processEnv: env, quiet: true });
  return `http://localhost:${process.env.PORT || env.PORT || 3000}`;
}

function parseArgs(argv) {
  const defaultUrl = localAppUrl();
  const opts = {
    apps: [defaultUrl, defaultUrl, defaultUrl],
    cases: [1, 2, 3, 4, 5],
    runs: 3,
    out: 'test-logs',
    log: null,
  };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].replace(/^--/, '');
    const value = argv[i + 1];
    if (!(key in opts) || value === undefined) throw new Error(`Unknown or incomplete option: ${argv[i]}`);
    i++;
    const list = value.split(',').map((s) => s.trim()).filter(Boolean);
    switch (key) {
      case 'apps':
        opts.apps = list.map((u) => u.replace(/\/+$/, ''));
        while (opts.apps.length < 3) opts.apps.push(opts.apps[0]);
        break;
      case 'cases':
        opts.cases = list.map(Number);
        if (opts.cases.some((c) => !CASE_NAMES[c])) throw new Error('--cases must be from 1, 2, 3, 4, 5');
        break;
      case 'runs':
        opts.runs = Number(value);
        break;
      case 'out':
        opts.out = value;
        break;
      case 'log':
        opts.log = value;
        break;
    }
  }
  return opts;
}

async function postJson(url, body) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json' },
    body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`HTTP ${res.status}: ${data.error || res.statusText}`);
  return data;
}

async function getJson(url) {
  const res = await fetch(url, { headers: { accept: 'application/json' } });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`HTTP ${res.status}: ${data.error || res.statusText}`);
  return data;
}

async function postForm(url, fields) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams(fields),
    redirect: 'manual',
  });
  if (res.status >= 400) throw new Error(`Form POST failed: HTTP ${res.status}`);
}

async function readFilm(appUrl, filmId) {
  const res = await fetch(`${appUrl}/films/${filmId}`);
  const html = await res.text();
  const titleMatch = html.match(/<h1[^>]*>([^<]+)<\/h1>/i);
  const stockMatch = html.match(/Stock<\/dt>\s*<dd>(\d+)<\/dd>/i);
  const rateMatch = html.match(/Rental rate<\/dt>\s*<dd>\$?([0-9.]+)<\/dd>/i);
  const durMatch = html.match(/Rental duration<\/dt>\s*<dd>(\d+)/i);
  const servedMatch = html.match(/data read from Node\s+(\d+)/i);
  return {
    title: titleMatch ? titleMatch[1].trim() : `FILM ${filmId}`,
    stock: stockMatch ? Number(stockMatch[1]) : null,
    rental_rate: rateMatch ? rateMatch[1] : '0.99',
    rental_duration: durMatch ? Number(durMatch[1]) : 3,
    servedBy: servedMatch ? Number(servedMatch[1]) : null,
  };
}

// Captures row state across Node 1, Node 2, and Node 3 for a film.
// Uses each node's app (which prefers its local copy) and inspects the footer's
// "data read from Node X" to detect when a node is offline and failed over.
async function readClusterState(apps, filmId, statusNodes = []) {
  const [n1Url, n2Url, n3Url] = apps;
  const frag = filmId % 2 === 1 ? 2 : 3;
  const upMap = Object.fromEntries(statusNodes.map((n) => [n.nodeId, n.up]));

  const readNode = async (nodeId, url) => {
    if (nodeId !== 1 && nodeId !== frag) {
      return { nodeId, holdsFilm: false, status: 'N/A (not in fragment)', stock: null };
    }
    if (upMap[nodeId] === false) {
      return { nodeId, holdsFilm: true, up: false, status: 'OFFLINE (simulated crash)', stock: null };
    }
    const film = await readFilm(url, filmId);
    if (film.servedBy && film.servedBy !== nodeId) {
      return {
        nodeId,
        holdsFilm: true,
        up: false,
        status: `OFFLINE (read failed over to Node ${film.servedBy})`,
        stock: null,
        servedBy: film.servedBy,
      };
    }
    return {
      nodeId,
      holdsFilm: true,
      up: true,
      status: `ONLINE (stock=${film.stock}, servedBy=Node ${film.servedBy ?? nodeId})`,
      stock: film.stock,
      servedBy: film.servedBy ?? nodeId,
      film,
    };
  };

  const [n1, n2, n3] = await Promise.all([
    readNode(1, n1Url),
    readNode(2, n2Url),
    readNode(3, n3Url),
  ]);
  return { node1: n1, node2: n2, node3: n3 };
}

function formatClusterState(state) {
  if (!state) return 'n/a';
  return `Node 1: ${state.node1.status} | Node 2: ${state.node2.status} | Node 3: ${state.node3.status}`;
}

async function readClusterCheck(n1Url) {
  try {
    const report = await getJson(`${n1Url}/reports/data.json`);
    return {
      filmsMatch: Boolean(report.check?.filmsMatch),
      stockMatch: Boolean(report.check?.stockMatch),
      misplaced: report.check?.misplaced ?? null,
      rowCounts: Object.fromEntries((report.nodes || []).map((n) => [`node${n.nodeId}`, n.up ? n.totals?.films : 'OFFLINE'])),
      totalStock: Object.fromEntries((report.nodes || []).map((n) => [`node${n.nodeId}`, n.up ? n.totals?.stock : 'OFFLINE'])),
    };
  } catch (err) {
    return { error: err.message };
  }
}

function formatRunLogEntry(r, totalRuns) {
  const lines = [
    `================================================================================`,
    `[Case ${r.caseNo}: ${CASE_NAMES[r.caseNo]}] Run ${r.run}/${totalRuns} | Film ID: ${r.filmId}`,
    `  Start Time    : ${r.startedAt ?? 'n/a'}`,
    `  End Time      : ${r.endedAt ?? 'n/a'} (Duration: ${r.durationMs ?? 'n/a'} ms)`,
    `  Initial State : ${formatClusterState(r.initialState)}`,
    `  Actions       :`,
  ];
  for (const step of r.actions || []) {
    lines.push(`    - ${step}`);
  }
  lines.push(`  Log Status    : ${r.logTransition ?? 'n/a'}`);
  lines.push(`  Final State   : ${formatClusterState(r.finalState)}`);
  if (r.clusterCheck) {
    lines.push(
      `  Cluster Check : filmsMatch=${r.clusterCheck.filmsMatch}, stockMatch=${r.clusterCheck.stockMatch}, misplaced=${r.clusterCheck.misplaced}` +
      ` (rows: N1=${r.clusterCheck.rowCounts?.node1}, N2=${r.clusterCheck.rowCounts?.node2}, N3=${r.clusterCheck.rowCounts?.node3})`,
    );
  }
  lines.push(`  Outcome       : ${r.detail}`);
  lines.push(`  Verdict       : ${r.pass ? 'PASS' : 'FAIL'}`);
  return `${lines.join('\n')}\n`;
}

async function executeRun(opts, run) {
  const [n1Url, n2Url, n3Url] = opts.apps;
  const results = [];

  // Ensure all nodes start online before capturing baseline
  await postJson(`${n2Url}/nodes/1/toggle`, { online: true });
  await postJson(`${n1Url}/nodes/2/toggle`, { online: true });
  await postJson(`${n1Url}/nodes/3/toggle`, { online: true });

  // Save baseline films 1 (odd -> Node 2) and 2 (even -> Node 3)
  const base1 = await readFilm(n1Url, 1);
  const base2 = await readFilm(n1Url, 2);

  try {
    // --- CASE 1: Node 1 offline -> write odd film_id=1 on Node 2 ---
    const targetOddStock = (base1.stock ?? 10) + run;
    let case1QueuedLog = null;
    if (opts.cases.includes(1)) {
      const startedAt = new Date().toISOString();
      const start = Date.now();
      const statusBefore = await getJson(`${n2Url}/nodes/status.json`);
      const initialState = await readClusterState(opts.apps, 1, statusBefore.nodes);

      await postJson(`${n2Url}/nodes/1/toggle`, { online: false });
      await postForm(`${n2Url}/films/1`, {
        title: base1.title,
        stock: String(targetOddStock),
        rental_rate: String(base1.rental_rate),
        rental_duration: String(base1.rental_duration),
      });

      const statusAfter = await getJson(`${n2Url}/nodes/status.json`);
      case1QueuedLog = statusAfter.pendingLogs.find((l) => l.target_node === 1 && l.film_id === 1) || null;
      const finalState = await readClusterState(opts.apps, 1, statusAfter.nodes);
      const localWriteOk = finalState.node2.up && finalState.node2.stock === targetOddStock;
      const centralDown = !finalState.node1.up;
      const pass = Boolean(case1QueuedLog) && localWriteOk && centralDown;

      results.push({
        caseNo: 1,
        run,
        filmId: 1,
        startedAt,
        endedAt: new Date().toISOString(),
        initialState,
        finalState,
        actions: [
          `Simulated crash on Node 1 via POST ${n2Url}/nodes/1/toggle {online:false}`,
          `Updated film_id=1 via Node 2 (${n2Url}/films/1): stock ${base1.stock} -> ${targetOddStock}`,
          `Inspected Node 2 status & replication_log outbox via ${n2Url}/nodes/status.json`,
        ],
        logTransition: case1QueuedLog
          ? `INSERTED PENDING (log_id=${case1QueuedLog.log_id}, stored_on=Node ${case1QueuedLog.stored_on}, origin=Node ${case1QueuedLog.origin_node} -> target=Node ${case1QueuedLog.target_node}, op=${case1QueuedLog.op}, error=${case1QueuedLog.error_msg})`
          : 'NONE FOUND (expected PENDING log for Node 1)',
        pass,
        detail: pass
          ? `Node 2 accepted local write (stock=${targetOddStock}) while Node 1 offline; queued PENDING log_id=${case1QueuedLog.log_id} for Node 1`
          : `Failed Case 1 checks (queued=${Boolean(case1QueuedLog)}, node2Stock=${finalState.node2.stock}, node1Up=${finalState.node1.up})`,
        durationMs: Date.now() - start,
      });
    }

    // --- CASE 2: Node 1 recovers -> replays missed write ---
    if (opts.cases.includes(2)) {
      const startedAt = new Date().toISOString();
      const start = Date.now();
      const statusBefore = await getJson(`${n2Url}/nodes/status.json`);
      const initialState = await readClusterState(opts.apps, 1, statusBefore.nodes);
      const pendingBefore = statusBefore.pendingLogs.filter((l) => l.target_node === 1 && l.film_id === 1);

      const rec = await postJson(`${n2Url}/nodes/1/toggle`, { online: true });
      const statusAfter = await getJson(`${n1Url}/nodes/status.json`);
      const finalState = await readClusterState(opts.apps, 1, statusAfter.nodes);
      const pendingAfter = statusAfter.pendingLogs.filter((l) => l.target_node === 1 && l.film_id === 1);
      const clusterCheck = await readClusterCheck(n1Url);

      const replayOk = rec.recovered.some((r) => r.targetNode === 1 && r.filmId === 1 && r.ok);
      const replicasMatch = finalState.node1.up && finalState.node2.up &&
        finalState.node1.stock === targetOddStock && finalState.node2.stock === targetOddStock;
      const queueCleared = pendingAfter.length === 0;
      const clusterOk = clusterCheck.filmsMatch === true && clusterCheck.stockMatch === true && clusterCheck.misplaced === 0;
      const pass = replayOk && replicasMatch && queueCleared && clusterOk;

      const appliedIds = rec.recovered.filter((r) => r.targetNode === 1 && r.filmId === 1 && r.ok).map((r) => r.logId);
      results.push({
        caseNo: 2,
        run,
        filmId: 1,
        startedAt,
        endedAt: new Date().toISOString(),
        initialState,
        finalState,
        clusterCheck,
        actions: [
          `Brought Node 1 back ONLINE via POST ${n2Url}/nodes/1/toggle {online:true} (triggers bringOnline + replayNow)`,
          `Verified replication_log queue cleared via ${n1Url}/nodes/status.json`,
          `Read film_id=1 directly from Node 1 and Node 2 + verified 3-node fragment check via ${n1Url}/reports/data.json`,
        ],
        logTransition: `PENDING (${pendingBefore.map((l) => `log_id=${l.log_id}`).join(', ') || 'none'}) -> APPLIED (${appliedIds.map((id) => `log_id=${id}`).join(', ') || 'none'}); remaining PENDING for N1/film1: ${pendingAfter.length}`,
        pass,
        detail: `Node 1 recovered & replayed log(s) [${appliedIds.join(', ')}]; Node 1 stock=${finalState.node1.stock}, Node 2 stock=${finalState.node2.stock} (expected ${targetOddStock}); 3-node check=${clusterOk ? 'MATCH' : 'MISMATCH'}`,
        durationMs: Date.now() - start,
      });
    }

    // --- CASE 3: Node 3 offline -> write even film_id=2 on Node 1 ---
    const targetEvenStock = (base2.stock ?? 10) + run;
    let case3QueuedLog = null;
    if (opts.cases.includes(3)) {
      const startedAt = new Date().toISOString();
      const start = Date.now();
      const statusBefore = await getJson(`${n1Url}/nodes/status.json`);
      const initialState = await readClusterState(opts.apps, 2, statusBefore.nodes);

      await postJson(`${n1Url}/nodes/3/toggle`, { online: false });
      await postForm(`${n1Url}/films/2`, {
        title: base2.title,
        stock: String(targetEvenStock),
        rental_rate: String(base2.rental_rate),
        rental_duration: String(base2.rental_duration),
      });

      const statusAfter = await getJson(`${n1Url}/nodes/status.json`);
      case3QueuedLog = statusAfter.pendingLogs.find((l) => l.target_node === 3 && l.film_id === 2) || null;
      const finalState = await readClusterState(opts.apps, 2, statusAfter.nodes);
      const centralWriteOk = finalState.node1.up && finalState.node1.stock === targetEvenStock;
      const fragmentDown = !finalState.node3.up;
      const pass = Boolean(case3QueuedLog) && centralWriteOk && fragmentDown;

      results.push({
        caseNo: 3,
        run,
        filmId: 2,
        startedAt,
        endedAt: new Date().toISOString(),
        initialState,
        finalState,
        actions: [
          `Simulated crash on Node 3 via POST ${n1Url}/nodes/3/toggle {online:false}`,
          `Updated film_id=2 via Node 1 (${n1Url}/films/2): stock ${base2.stock} -> ${targetEvenStock}`,
          `Inspected Node 1 status & replication_log outbox via ${n1Url}/nodes/status.json`,
        ],
        logTransition: case3QueuedLog
          ? `INSERTED PENDING (log_id=${case3QueuedLog.log_id}, stored_on=Node ${case3QueuedLog.stored_on}, origin=Node ${case3QueuedLog.origin_node} -> target=Node ${case3QueuedLog.target_node}, op=${case3QueuedLog.op}, error=${case3QueuedLog.error_msg})`
          : 'NONE FOUND (expected PENDING log for Node 3)',
        pass,
        detail: pass
          ? `Node 1 accepted local write (stock=${targetEvenStock}) while Node 3 offline; queued PENDING log_id=${case3QueuedLog.log_id} for Node 3`
          : `Failed Case 3 checks (queued=${Boolean(case3QueuedLog)}, node1Stock=${finalState.node1.stock}, node3Up=${finalState.node3.up})`,
        durationMs: Date.now() - start,
      });
    }

    // --- CASE 4: Node 3 recovers -> replays missed write ---
    if (opts.cases.includes(4)) {
      const startedAt = new Date().toISOString();
      const start = Date.now();
      const statusBefore = await getJson(`${n1Url}/nodes/status.json`);
      const initialState = await readClusterState(opts.apps, 2, statusBefore.nodes);
      const pendingBefore = statusBefore.pendingLogs.filter((l) => l.target_node === 3 && l.film_id === 2);

      const rec = await postJson(`${n1Url}/nodes/3/toggle`, { online: true });
      const statusAfter = await getJson(`${n1Url}/nodes/status.json`);
      const finalState = await readClusterState(opts.apps, 2, statusAfter.nodes);
      const pendingAfter = statusAfter.pendingLogs.filter((l) => l.target_node === 3 && l.film_id === 2);
      const clusterCheck = await readClusterCheck(n1Url);

      const replayOk = rec.recovered.some((r) => r.targetNode === 3 && r.filmId === 2 && r.ok);
      const replicasMatch = finalState.node1.up && finalState.node3.up &&
        finalState.node1.stock === targetEvenStock && finalState.node3.stock === targetEvenStock;
      const queueCleared = pendingAfter.length === 0;
      const clusterOk = clusterCheck.filmsMatch === true && clusterCheck.stockMatch === true && clusterCheck.misplaced === 0;
      const pass = replayOk && replicasMatch && queueCleared && clusterOk;

      const appliedIds = rec.recovered.filter((r) => r.targetNode === 3 && r.filmId === 2 && r.ok).map((r) => r.logId);
      results.push({
        caseNo: 4,
        run,
        filmId: 2,
        startedAt,
        endedAt: new Date().toISOString(),
        initialState,
        finalState,
        clusterCheck,
        actions: [
          `Brought Node 3 back ONLINE via POST ${n1Url}/nodes/3/toggle {online:true} (triggers bringOnline + replayNow)`,
          `Verified replication_log queue cleared via ${n1Url}/nodes/status.json`,
          `Read film_id=2 directly from Node 1 and Node 3 + verified 3-node fragment check via ${n1Url}/reports/data.json`,
        ],
        logTransition: `PENDING (${pendingBefore.map((l) => `log_id=${l.log_id}`).join(', ') || 'none'}) -> APPLIED (${appliedIds.map((id) => `log_id=${id}`).join(', ') || 'none'}); remaining PENDING for N3/film2: ${pendingAfter.length}`,
        pass,
        detail: `Node 3 recovered & replayed log(s) [${appliedIds.join(', ')}]; Node 1 stock=${finalState.node1.stock}, Node 3 stock=${finalState.node3.stock} (expected ${targetEvenStock}); 3-node check=${clusterOk ? 'MATCH' : 'MISMATCH'}`,
        durationMs: Date.now() - start,
      });
    }
  } finally {
    // Restore nodes online and revert test films back to original stock
    await postJson(`${n2Url}/nodes/1/toggle`, { online: true }).catch(() => {});
    await postJson(`${n1Url}/nodes/2/toggle`, { online: true }).catch(() => {});
    await postJson(`${n1Url}/nodes/3/toggle`, { online: true }).catch(() => {});
    if (base1.stock != null) {
      await postForm(`${n1Url}/films/1`, {
        title: base1.title,
        stock: String(base1.stock),
        rental_rate: String(base1.rental_rate),
        rental_duration: String(base1.rental_duration),
      }).catch(() => {});
    }
    if (base2.stock != null) {
      await postForm(`${n1Url}/films/2`, {
        title: base2.title,
        stock: String(base2.stock),
        rental_rate: String(base2.rental_rate),
        rental_duration: String(base2.rental_duration),
      }).catch(() => {});
    }
  }

  return results;
}

// --- CASE 5: concurrent transactions while a node fails and recovers ---
// Wave 1 runs while Node 3 is down: two apps write film 2 at the same moment,
// a third writes film 4 (both held by Node 3), and film 1 (Node 2) is written
// as a control. Wave 2 runs at the same moment as Node 3 is brought back, so
// writes race the replay. Afterwards every copy must agree with Node 1 and
// with the last committed write, and nothing may be left PENDING.
function filmFields(base, stock) {
  return {
    title: base.title,
    stock: String(stock),
    rental_rate: String(base.rental_rate),
    rental_duration: String(base.rental_duration),
  };
}

async function waitForQueue(appUrl, isRelevant, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let pending = [];
  do {
    const status = await getJson(`${appUrl}/nodes/status.json`);
    pending = status.pendingLogs.filter(isRelevant);
    if (!pending.length) return { pending, status };
    await sleep(1000);
  } while (Date.now() < deadline);
  return { pending, status: await getJson(`${appUrl}/nodes/status.json`) };
}

async function executeConcurrentRun(opts, run) {
  const [n1Url, n2Url, n3Url] = opts.apps;
  const startedAt = new Date().toISOString();
  const start = Date.now();
  const actions = [];
  const failures = [];
  const films = [1, 2, 4];

  for (const id of [1, 2, 3]) await postJson(`${id === 1 ? n2Url : n1Url}/nodes/${id}/toggle`, { online: true });
  const base = {};
  for (const id of films) base[id] = await readFilm(n1Url, id);
  const statusBefore = await getJson(`${n1Url}/nodes/status.json`);
  const initialState = await readClusterState(opts.apps, 2, statusBefore.nodes);

  // Distinct values per write, so the final stock shows which write won.
  const v = (id, offset) => (base[id].stock ?? 10) + offset + run;
  const write = async (label, appUrl, id, stock) => {
    try {
      await postForm(`${appUrl}/films/${id}`, filmFields(base[id], stock));
      return `${label}: film ${id} stock -> ${stock} committed`;
    } catch (err) {
      failures.push(`${label} failed: ${err.message}`);
      return `${label}: film ${id} stock -> ${stock} FAILED (${err.message})`;
    }
  };

  try {
    await postJson(`${n1Url}/nodes/3/toggle`, { online: false });
    actions.push(`Simulated crash on Node 3 via ${n1Url} (announced to all apps)`);

    // Wave 1: Node 3 down, four writes at once from all three apps.
    const wave1 = await Promise.all([
      write('W1a via Node 1 app', n1Url, 2, v(2, 10)),
      write('W1b via Node 2 app', n2Url, 2, v(2, 20)),
      write('W1c via Node 3 app', n3Url, 4, v(4, 10)),
      write('W1d via Node 2 app', n2Url, 1, v(1, 10)),
    ]);
    actions.push(`Wave 1 (concurrent, Node 3 down): ${wave1.join('; ')}`);

    const midStatus = await getJson(`${n1Url}/nodes/status.json`);
    const queued = midStatus.pendingLogs.filter((l) => l.target_node === 3 && [2, 4].includes(l.film_id));
    const queuedFilms = new Set(queued.map((l) => l.film_id));
    if (!queuedFilms.has(2) || !queuedFilms.has(4)) failures.push(`expected PENDING entries for films 2 and 4, found films [${[...queuedFilms].join(', ')}]`);
    const midCentral = await readFilm(n1Url, 2);
    if (![v(2, 10), v(2, 20)].includes(midCentral.stock)) failures.push(`Node 1 film 2 stock ${midCentral.stock} is neither wave 1 write`);
    actions.push(`While down: ${queued.length} PENDING entr${queued.length === 1 ? 'y' : 'ies'} for Node 3 (log_id ${queued.map((l) => l.log_id).join(', ')}); Node 1 film 2 stock=${midCentral.stock} (one of the two concurrent writes won)`);

    // Wave 2: bring Node 3 back while two more writes run.
    const [recovery, ...wave2] = await Promise.all([
      postJson(`${n1Url}/nodes/3/toggle`, { online: true }),
      write('W2a via Node 3 app', n3Url, 2, v(2, 30)),
      write('W2b via Node 2 app', n2Url, 4, v(4, 30)),
    ]);
    const applied = (recovery.recovered || []).filter((r) => r.ok);
    actions.push(`Wave 2 (concurrent with recovery): Node 3 brought ONLINE, ${applied.length} entr${applied.length === 1 ? 'y' : 'ies'} replayed by bringOnline; ${wave2.join('; ')}`);

    // A wave 2 write that saw Node 3 as still down is logged after
    // bringOnline ran; it is picked up by the next replay.
    await postJson(`${n1Url}/nodes/recover`, {});
    const { pending, status } = await waitForQueue(n1Url, (l) => l.target_node === 3 && [2, 4].includes(l.film_id));
    if (pending.length) failures.push(`${pending.length} entr${pending.length === 1 ? 'y' : 'ies'} still PENDING for Node 3`);
    actions.push(`Ran recovery replay; PENDING for Node 3 afterwards: ${pending.length}`);

    const states = {};
    for (const id of films) states[id] = await readClusterState(opts.apps, id, status.nodes);
    const expected = { 1: v(1, 10), 2: v(2, 30), 4: v(4, 30) };
    for (const id of films) {
      const frag = id % 2 === 1 ? 'node2' : 'node3';
      const s = states[id];
      if (!s.node1.up || !s[frag].up) failures.push(`film ${id}: a copy is unreadable`);
      else if (s.node1.stock !== expected[id] || s[frag].stock !== expected[id]) {
        failures.push(`film ${id}: Node 1=${s.node1.stock}, ${frag}=${s[frag].stock}, expected ${expected[id]}`);
      }
    }
    const clusterCheck = await readClusterCheck(n1Url);
    if (!(clusterCheck.filmsMatch && clusterCheck.stockMatch && clusterCheck.misplaced === 0)) failures.push('3-node check MISMATCH');

    const pass = failures.length === 0;
    return {
      caseNo: 5,
      run,
      filmId: '1, 2, 4',
      startedAt,
      endedAt: new Date().toISOString(),
      initialState,
      finalState: states[2],
      clusterCheck,
      actions,
      logTransition: `PENDING (${queued.map((l) => `log_id=${l.log_id}`).join(', ') || 'none'}) -> remaining PENDING: ${pending.length}`,
      pass,
      detail: pass
        ? `6 concurrent writes across 3 apps; copies agree after recovery (film 2=${expected[2]}, film 4=${expected[4]}, film 1=${expected[1]}); 3-node check=MATCH`
        : `Failed: ${failures.join('; ')}`,
      durationMs: Date.now() - start,
    };
  } catch (err) {
    return {
      caseNo: 5, run, filmId: '1, 2, 4', startedAt, endedAt: new Date().toISOString(), initialState, actions,
      pass: false, detail: `Error: ${err.message}`, durationMs: Date.now() - start,
    };
  } finally {
    for (const id of [1, 2, 3]) await postJson(`${id === 1 ? n2Url : n1Url}/nodes/${id}/toggle`, { online: true }).catch(() => {});
    for (const id of films) {
      if (base[id].stock != null) await postForm(`${n1Url}/films/${id}`, filmFields(base[id], base[id].stock)).catch(() => {});
    }
  }
}

function toMarkdown(results, opts, startedAt) {
  const passed = results.filter((r) => r.pass).length;
  const lines = [
    '# Global Failure & Recovery Test Results (Step 4)',
    '',
    `- Started: ${startedAt}`,
    `- Apps: ${opts.apps.join(', ')}`,
    `- **${passed} of ${results.length} runs passed**`,
    '',
    '| # | Case | Description | Run | Film | Result | Outcome | Time |',
    '|---|---|---|---|---|---|---|---|',
  ];
  results.forEach((r, i) => {
    lines.push(`| ${i + 1} | ${r.caseNo} | ${CASE_NAMES[r.caseNo]} | ${r.run} | ${r.filmId} | ${r.pass ? 'PASS' : '**FAIL**'} | ${r.detail} | ${r.durationMs} ms |`);
  });
  return `${lines.join('\n')}\n`;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const startedAt = new Date().toISOString();
  const stamp = startedAt.replace(/[:.]/g, '-').slice(0, 19);
  fs.mkdirSync(opts.out, { recursive: true });
  const jsonlPath = path.join(opts.out, `recovery-${stamp}.jsonl`);
  const mdPath = path.join(opts.out, `recovery-${stamp}.md`);
  const logPath = opts.log ? path.resolve(opts.log) : null;
  if (logPath) {
    fs.mkdirSync(path.dirname(logPath), { recursive: true });
    fs.writeFileSync(
      logPath,
      [
        `MCO2 STEP 4 — GLOBAL FAILURE & RECOVERY TEST SUITE LOG`,
        `Started : ${startedAt}`,
        `Apps    : ${opts.apps.join(', ')}`,
        `Cases   : ${opts.cases.join(', ')}`,
        `Runs    : ${opts.runs} per case`,
        ``,
      ].join('\n'),
    );
  }

  const allResults = [];
  for (let run = 1; run <= opts.runs; run++) {
    const runResults = opts.cases.some((c) => c <= 4) ? await executeRun(opts, run) : [];
    if (opts.cases.includes(5)) runResults.push(await executeConcurrentRun(opts, run));
    for (const r of runResults) {
      allResults.push(r);
      fs.appendFileSync(jsonlPath, `${JSON.stringify({ ...r, at: r.endedAt || new Date().toISOString() })}\n`);
      if (logPath) fs.appendFileSync(logPath, formatRunLogEntry(r, opts.runs));
      console.log(`[Run ${run}/${opts.runs}] Case ${r.caseNo}  ${r.pass ? 'PASS' : 'FAIL'} — ${r.detail}`);
    }
  }

  fs.writeFileSync(mdPath, toMarkdown(allResults, opts, startedAt));
  const passed = allResults.filter((r) => r.pass).length;
  const endedAt = new Date().toISOString();
  if (logPath) {
    fs.appendFileSync(
      logPath,
      `\n================================================================================\nSUITE SUMMARY: ${passed}/${allResults.length} PASSED | Finished: ${endedAt}\n`,
    );
  }
  console.log(`\n${passed}/${allResults.length} passed`);
  console.log(`Full log: ${jsonlPath}`);
  console.log(`Summary:  ${mdPath}`);
  if (logPath) console.log(`Text log: ${logPath}`);
  process.exitCode = passed === allResults.length ? 0 : 1;
}

if (require.main === module) {
  main().catch((err) => {
    console.error(err.message);
    process.exitCode = 2;
  });
}

module.exports = { parseArgs, toMarkdown, formatRunLogEntry };
