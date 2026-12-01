const express = require('express');
const config = require('../config');
const { ping, setNodeOnline, simulatedDownNodes } = require('../db/pools');
const { FRAGMENT_PREDICATE } = require('../db/fragment');
const { getPendingLogs, getRecentLogs, replayPendingLogs, bringOnline } = require('../services/replication');
const { announceToPeers, PROPAGATED_HEADER } = require('../services/crashSimulation');

const router = express.Router();

const ROLE = {
  1: 'Central node: all rows',
  2: `Fragment: ${FRAGMENT_PREDICATE[2]}`,
  3: `Fragment: ${FRAGMENT_PREDICATE[3]}`,
};

router.get('/', async (req, res) => {
  const statuses = await Promise.all([1, 2, 3].map(ping));
  const [pendingLogs, recentLogs] = await Promise.all([getPendingLogs(), getRecentLogs(20)]);
  const nodes = statuses.map((s) => ({
    ...s,
    role: ROLE[s.nodeId],
    host: `${config.nodes[s.nodeId].host}:${config.nodes[s.nodeId].port}`,
  }));
  const [n1, n2, n3] = nodes;
  const fragmentsAddUp = n1.up && n2.up && n3.up ? n2.rows + n3.rows === n1.rows : null;
  res.render('nodes', { title: 'Nodes', nodes, fragmentsAddUp, pendingLogs, recentLogs, isolationLevel: config.isolationLevel });
});

router.post('/:id/toggle', async (req, res) => {
  const id = Number(req.params.id);
  if (![1, 2, 3].includes(id)) return res.status(400).json({ error: 'Node ID must be 1, 2, or 3' });
  const online = req.body.online === true || req.body.online === 'true' || req.body.online === '1';
  // A toggle passed on by another app only updates this app's list. The app
  // the user clicked also replays missed changes and tells the other apps.
  const propagated = req.get(PROPAGATED_HEADER) === '1';
  let recovered = [];
  if (online && !propagated) recovered = await bringOnline(id);
  else setNodeOnline(id, online);
  const peers = propagated ? [] : await announceToPeers(id, online);
  const state = { nodeId: id, simulatedOnline: online };

  if (req.headers.accept?.includes('application/json') || req.is('application/json')) {
    return res.json({ ...state, recovered, peers });
  }
  const unreached = peers.filter((p) => !p.ok);
  const msg = [
    online
      ? `Node ${id} brought ONLINE (${recovered.filter((r) => r.ok).length} pending log(s) applied).`
      : `Node ${id} simulated OFFLINE.`,
    unreached.length
      ? `Could not tell the app on ${unreached.map((p) => `Node ${p.nodeId} (${p.error})`).join(' or ')}, so it may still see Node ${id} as ${online ? 'offline' : 'online'}.`
      : `All apps were told.`,
  ].join(' ');
  res.redirect(`/nodes?notice=${encodeURIComponent(msg)}&level=${online && !unreached.length ? 'ok' : 'warn'}`);
});

// Which nodes this app treats as crashed; a restarting app copies it.
router.get('/sim-state.json', (req, res) => {
  res.json({ servedBy: config.nodeId, down: simulatedDownNodes() });
});

router.post('/recover', async (req, res) => {
  const targetNode = req.body.targetNode ? Number(req.body.targetNode) : null;
  const replayed = await replayPendingLogs(targetNode);
  if (req.headers.accept?.includes('application/json') || req.is('application/json')) {
    return res.json({ replayed });
  }
  const count = replayed.filter((r) => r.ok).length;
  res.redirect(`/nodes?notice=${encodeURIComponent(`Recovery complete: ${count} pending log(s) applied.`)}&level=ok`);
});

// JSON form of the same check, for test scripts and uptime monitors.
router.get('/status.json', async (req, res) => {
  res.json({
    servedBy: config.nodeId,
    nodes: await Promise.all([1, 2, 3].map(ping)),
    pendingLogs: await getPendingLogs(),
    recentLogs: await getRecentLogs(20),
  });
});

module.exports = router;
