const test = require('node:test');
const assert = require('node:assert');
const { parseArgs, toMarkdown, formatRunLogEntry } = require('../scripts/recovery-tests');
const { setNodeOnline, isSimulatedDown, getPool } = require('../src/db/pools');

test('crash toggle marks node offline and online cleanly', () => {
  setNodeOnline(2, false);
  assert.strictEqual(isSimulatedDown(2), true);
  assert.throws(() => getPool(2), /Simulated outage/);

  setNodeOnline(2, true);
  assert.strictEqual(isSimulatedDown(2), false);
});

test('recovery CLI parser handles --apps, --cases, --runs, and --log', () => {
  const opts = parseArgs(['--apps', 'http://n1:3000,http://n2:3000,http://n3:3000', '--cases', '1,2', '--runs', '4', '--log', '../test_logs/recovery_runs.log']);
  assert.deepStrictEqual(opts.apps, ['http://n1:3000', 'http://n2:3000', 'http://n3:3000']);
  assert.deepStrictEqual(opts.cases, [1, 2]);
  assert.strictEqual(opts.runs, 4);
  assert.strictEqual(opts.log, '../test_logs/recovery_runs.log');
});

test('toMarkdown generates summary table for report appendix', () => {
  const md = toMarkdown(
    [{ caseNo: 1, run: 1, filmId: 1, pass: true, detail: 'Queued log', durationMs: 45 }],
    { apps: ['http://n1:3000'] },
    '2026-11-28T00:00:00.000Z',
  );
  assert.match(md, /1 of 1 runs passed/);
  assert.match(md, /Queued log/);
});

test('formatRunLogEntry includes run counter, timestamps, 3-node state, and verdict', () => {
  const entry = formatRunLogEntry({
    caseNo: 2,
    run: 1,
    filmId: 1,
    startedAt: '2026-12-01T08:00:00.000Z',
    endedAt: '2026-12-01T08:00:01.000Z',
    durationMs: 120,
    initialState: {
      node1: { status: 'OFFLINE (simulated crash)' },
      node2: { status: 'ONLINE (stock=40, servedBy=Node 2)' },
      node3: { status: 'N/A (not in fragment)' },
    },
    finalState: {
      node1: { status: 'ONLINE (stock=40, servedBy=Node 1)' },
      node2: { status: 'ONLINE (stock=40, servedBy=Node 2)' },
      node3: { status: 'N/A (not in fragment)' },
    },
    actions: ['Brought Node 1 back ONLINE'],
    logTransition: 'PENDING (log_id=1) -> APPLIED (log_id=1)',
    detail: 'Node 1 recovered',
    pass: true,
  }, 3);
  assert.match(entry, /Run 1\/3/);
  assert.match(entry, /PENDING \(log_id=1\) -> APPLIED \(log_id=1\)/);
  assert.match(entry, /Verdict\s+: PASS/);
});

test('recovery CLI runs Case 5 (concurrent writes) by default and rejects unknown cases', () => {
  assert.deepStrictEqual(parseArgs([]).cases, [1, 2, 3, 4, 5]);
  assert.deepStrictEqual(parseArgs(['--cases', '5']).cases, [5]);
  assert.throws(() => parseArgs(['--cases', '6']), /--cases must be from/);
});
