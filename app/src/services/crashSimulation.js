// Simulated crashes, shared by all three apps.
//
// Each app keeps its own list of "down" nodes (db/pools.js). When someone
// crashes or recovers a node on one app, that app tells the other two, so the
// node looks down (or back up) to every app, like a real crash. An app that
// starts up asks the others which nodes are currently down.

const config = require('../config');
const { setNodeOnline, simulatedDownNodes } = require('../db/pools');

const PROPAGATED_HEADER = 'x-mco2-propagated';
const PEER_TIMEOUT_MS = 3000;

// fetch() hides the real reason (ECONNREFUSED, ...) inside err.cause.
function networkError(err) {
  if (err.name === 'TimeoutError') return 'no answer';
  return err.cause?.code || err.cause?.errors?.[0]?.code || err.cause?.message || err.message;
}

// Tells the other apps that nodeId went down or came back. Never throws:
// returns one { nodeId, url, ok, error? } per peer.
async function announceToPeers(nodeId, online, peers = config.peerApps()) {
  return Promise.all(
    peers.map(async (peer) => {
      try {
        const res = await fetch(`${peer.url}/nodes/${nodeId}/toggle`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', accept: 'application/json', [PROPAGATED_HEADER]: '1' },
          body: JSON.stringify({ online }),
          signal: AbortSignal.timeout(PEER_TIMEOUT_MS),
        });
        return res.ok ? { nodeId: peer.nodeId, url: peer.url, ok: true } : { nodeId: peer.nodeId, url: peer.url, ok: false, error: `HTTP ${res.status}` };
      } catch (err) {
        return { nodeId: peer.nodeId, url: peer.url, ok: false, error: networkError(err) };
      }
    }),
  );
}

// On startup: copy the list of down nodes from the first peer that answers.
async function syncFromPeers(peers = config.peerApps()) {
  for (const peer of peers) {
    try {
      const res = await fetch(`${peer.url}/nodes/sim-state.json`, { signal: AbortSignal.timeout(PEER_TIMEOUT_MS) });
      if (!res.ok) continue;
      const { down = [] } = await res.json();
      for (const id of down) setNodeOnline(id, false);
      if (down.length) console.log(`Simulated crash state from Node ${peer.nodeId}'s app: Node ${down.join(', ')} down`);
      return down;
    } catch {
      // try the next peer
    }
  }
  return simulatedDownNodes();
}

module.exports = { announceToPeers, syncFromPeers, PROPAGATED_HEADER };
