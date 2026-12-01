const test = require('node:test');
const assert = require('node:assert');
const http = require('http');
const { writeOrder } = require('../src/db/fragment');
const { setNodeOnline, isSimulatedDown } = require('../src/db/pools');
const { prepareReplication, groupPending, recordRetry } = require('../src/services/replication');
const { announceToPeers, syncFromPeers, PROPAGATED_HEADER } = require('../src/services/crashSimulation');
const config = require('../src/config');

test('writes go to the central node first, the fragment only as a fallback', () => {
  assert.deepStrictEqual(writeOrder(7), [1, 2]);
  assert.deepStrictEqual(writeOrder(8), [1, 3]);
});

test('pending entries for the same film and node collapse into one sync', () => {
  const groups = groupPending([
    { log_id: 1, film_id: 7, target_node: 1, storedOn: 2 },
    { log_id: 2, film_id: 7, target_node: 1, storedOn: 2 },
    { log_id: 9, film_id: 8, target_node: 3, storedOn: 1 },
  ]);
  assert.deepStrictEqual(groups.map((g) => [g.filmId, g.targetNode, g.entries.length]), [[7, 1, 2], [8, 3, 1]]);
});

test('a write whose other node is down is logged in the write\'s own transaction', async () => {
  // Stand-in for the write's connection: records what is executed through it.
  const executed = [];
  const originConn = { execute: async (sql, params) => { executed.push({ sql, params }); return [{ insertId: 42 }]; } };
  setNodeOnline(2, false);
  try {
    const handle = await prepareReplication(originConn, {
      op: 'update', filmId: 7, origin: 1,
      film: { film_id: 7, title: 'X', stock: 15, rental_rate: 0.99, rental_duration: 3 },
    });
    assert.deepStrictEqual(handle.results.map((r) => [r.nodeId, r.ok, r.logged, r.logId]), [[2, false, true, 42]]);
    assert.strictEqual(executed.length, 1);
    assert.match(executed[0].sql, /INSERT INTO replication_log/);
    assert.deepStrictEqual(executed[0].params.slice(0, 4), [1, 2, 'update', 7]);
    assert.deepStrictEqual(await handle.commit(), handle.results, 'nothing else to commit');
  } finally {
    setNodeOnline(2, true);
  }
});

test('if the log entry cannot be written, the write is refused', async () => {
  const originConn = { execute: async () => { throw Object.assign(new Error('table missing'), { code: 'ER_NO_SUCH_TABLE' }); } };
  setNodeOnline(3, false);
  try {
    await assert.rejects(
      prepareReplication(originConn, { op: 'delete', filmId: 8, origin: 1 }),
      /table missing/,
    );
  } finally {
    setNodeOnline(3, true);
  }
});

test('peer apps default to each node\'s host and this app\'s port, and can be overridden', () => {
  const peers = config.peerApps({ APP2_URL: 'http://example:8080/' });
  assert.ok(peers.every((p) => p.nodeId !== config.nodeId));
  const p2 = peers.find((p) => p.nodeId === 2);
  if (p2) assert.strictEqual(p2.url, 'http://example:8080');
  const p3 = peers.find((p) => p.nodeId === 3);
  if (p3) assert.strictEqual(p3.url, `http://${config.nodes[3].host}:${config.port}`);
});

function fakePeer(handler) {
  const server = http.createServer(handler);
  return new Promise((resolve) => server.listen(0, () => resolve({ server, url: `http://127.0.0.1:${server.address().port}` })));
}

test('a simulated crash is announced to every peer app, marked as passed on', async () => {
  const seen = [];
  const { server, url } = await fakePeer((req, res) => {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      seen.push({ path: req.url, header: req.headers[PROPAGATED_HEADER], body: JSON.parse(body) });
      res.end('{}');
    });
  });
  try {
    const results = await announceToPeers(1, false, [{ nodeId: 2, url }, { nodeId: 3, url: 'http://127.0.0.1:9' }]);
    assert.deepStrictEqual(seen, [{ path: '/nodes/1/toggle', header: '1', body: { online: false } }]);
    assert.deepStrictEqual(results.map((r) => [r.nodeId, r.ok]), [[2, true], [3, false]]);
  } finally {
    server.close();
  }
});

test('a starting app copies the crashed nodes from a peer', async () => {
  const { server, url } = await fakePeer((req, res) => res.end(JSON.stringify({ down: [3] })));
  try {
    const down = await syncFromPeers([{ nodeId: 9, url: 'http://127.0.0.1:9' }, { nodeId: 2, url }]);
    assert.deepStrictEqual(down, [3]);
    assert.strictEqual(isSimulatedDown(3), true);
  } finally {
    setNodeOnline(3, true);
    server.close();
  }
});

test('Case 1 failure capture: fragment write queues PENDING log for offline central Node 1', async () => {
  const executed = [];
  const originConn = { execute: async (sql, params) => { executed.push({ sql, params }); return [{ insertId: 99 }]; } };
  setNodeOnline(1, false);
  try {
    const handle = await prepareReplication(originConn, {
      op: 'update', filmId: 1, origin: 2,
      film: { film_id: 1, title: 'Burning Specter', stock: 40, rental_rate: 2.99, rental_duration: 6 },
    });
    assert.deepStrictEqual(handle.results.map((r) => [r.nodeId, r.ok, r.logged, r.logNode, r.logId]), [[1, false, true, 2, 99]]);
    assert.strictEqual(executed.length, 1);
    assert.deepStrictEqual(executed[0].params.slice(0, 4), [2, 1, 'update', 1]);
  } finally {
    setNodeOnline(1, true);
  }
});

test('recordRetry increments retry_count and falls back gracefully on legacy schema', async () => {
  const calls = [];
  await recordRetry(2, 7, 'ECONNREFUSED', {
    execute: async (sql, params) => { calls.push({ sql, params }); },
  });
  assert.strictEqual(calls.length, 1);
  assert.match(calls[0].sql, /retry_count = retry_count \+ 1/);
  assert.deepStrictEqual(calls[0].params, ['ECONNREFUSED', 7]);

  const fallbackCalls = [];
  await recordRetry(2, 8, 'ETIMEDOUT', {
    execute: async (sql, params) => {
      fallbackCalls.push({ sql, params });
      if (/retry_count/.test(sql)) {
        const err = new Error('Unknown column retry_count');
        err.code = 'ER_BAD_FIELD_ERROR';
        throw err;
      }
    },
  });
  assert.strictEqual(fallbackCalls.length, 2);
  assert.match(fallbackCalls[1].sql, /SET error_msg = \?/);
  assert.deepStrictEqual(fallbackCalls[1].params, ['ETIMEDOUT', 8]);
});

test('recordRetry does not throw when the node holding the log entry is down', async () => {
  setNodeOnline(2, false);
  try {
    await recordRetry(2, 7, 'ECONNREFUSED');
  } finally {
    setNodeOnline(2, true);
  }
});
