import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { once } from 'node:events';
import { createHash } from 'node:crypto';
import { io } from 'socket.io-client';
import TapProtocol from '../../tap-reader/src/TapProtocol.mjs';
import { TapWriterOrdTapMirror } from '../src/mirror.mjs';

process.env.NODE_CONFIG = JSON.stringify({
  enableRestSSL: false,
  enableRestApiDocs: false,
  restCacheControl: { maxAge: 1, public: false },
  restHeaders: [],
  websocketPort: 0,
  websocketCORS: '*',
  host: '127.0.0.1'
});
process.env.SUPPRESS_NO_CONFIG_WARNING = '1';
process.env.NODE_CONFIG_STRICT_MODE = '0';

test('unchanged tap-reader REST routes read mirrored writer feed', async () => {
  const { mirror, dir } = await openMirrorForTapReader();
  const RestModule = (await import('../../tap-reader/src/RestModule.mjs')).default;
  const tapProtocol = new TapProtocol({ bee: mirror.bee });
  const rest = new RestModule({ tapProtocol, blockDownloader: null });

  try {
    await rest.fastify.ready();
    assert.deepEqual(await injectJson(rest, '/getCurrentBlock'), { result: 123 });
    assert.deepEqual(await injectJson(rest, '/getDeploymentsLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getDeployments?offset=0&max=10'), {
      result: [{ tick: 'tap', dec: 8 }]
    });
    assert.deepEqual(await injectJson(rest, '/getDeployment/tap'), {
      result: { tick: 'tap', dec: 8 }
    });
    assert.deepEqual(await injectJson(rest, '/getMintTokensLeft/tap'), { result: '900' });
    assert.deepEqual(await injectJson(rest, '/getBalance/address1/tap'), { result: '100' });
    assert.deepEqual(await injectJson(rest, '/getTransferable/address1/tap'), { result: '7' });
    assert.deepEqual(await injectJson(rest, '/getLock/cert-locki0:0'), {
      result: certifiedLockRecord()
    });
    assert.deepEqual(await injectJson(rest, '/getLockConsume/cert-locki0:0'), {
      result: certifiedLockConsumeRecord()
    });
  } finally {
    await rest.fastify.close();
    await mirror.close();
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test('unchanged tap-reader WebSocket commands read mirrored writer feed', async () => {
  const { mirror, dir } = await openMirrorForTapReader();
  const WebsocketModule = (await import('../../tap-reader/src/WebsocketModule.mjs')).default;
  const tapProtocol = new TapProtocol({ bee: mirror.bee });
  const originalLog = console.log;
  console.log = () => {};
  const ws = new WebsocketModule({ tapProtocol });

  try {
    if (!ws.io.httpServer.listening) await once(ws.io.httpServer, 'listening');
    const { port } = ws.io.httpServer.address();
    const socket = io(`http://127.0.0.1:${port}`, {
      reconnection: false,
      transports: ['websocket']
    });
    await once(socket, 'connect');

    assert.deepEqual(await socketGet(socket, 'currentBlock', []), { result: 123 });
    assert.deepEqual(await socketGet(socket, 'deploymentsLength', []), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'deployments', [0, 10]), {
      result: [{ tick: 'tap', dec: 8 }]
    });
    assert.deepEqual(await socketGet(socket, 'deployment', ['tap']), {
      result: { tick: 'tap', dec: 8 }
    });
    assert.deepEqual(await socketGet(socket, 'mintTokensLeft', ['tap']), { result: '900' });
    assert.deepEqual(await socketGet(socket, 'balance', ['address1', 'tap']), { result: '100' });
    assert.deepEqual(await socketGet(socket, 'transferable', ['address1', 'tap']), { result: '7' });

    socket.close();
  } finally {
    console.log = originalLog;
    await new Promise(resolve => ws.io.close(resolve));
    await mirror.close();
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function openMirrorForTapReader() {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-reader-api-'));
  const rows = [
    { key: 'dl', value: '1' },
    { key: 'dli/0', value: 'tap' },
    { key: 'd/"tap"', value: JSON.stringify({ tick: 'tap', dec: 8 }) },
    { key: 'dc/"tap"', value: '900' },
    { key: 'b/address1/"tap"', value: '100' },
    { key: 't/address1/"tap"', value: '7' },
    { key: 'l/cert-locki0:0', value: JSON.stringify(certifiedLockRecord()) },
    { key: 'lc/cert-locki0:0', value: JSON.stringify(certifiedLockConsumeRecord()) }
  ];
  const source = stateDigest(rows);
  const client = {
    async hello() {
      return { network: 'regtest', export_protocol: 'tap-writer-ordtap-v1' };
    },
    async stateDigest() {
      return { source_height: 124, ...source };
    },
    async snapshot({ afterKey }) {
      return afterKey
        ? { source_height: 124, rows: [], next_key: null }
        : { source_height: 124, rows, next_key: rows[rows.length - 1].key };
    }
  };
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    expectedNetwork: 'regtest',
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();
  return { mirror, dir };
}

function certifiedLockRecord() {
  return {
    id: 'cert-locki0:0',
    owner: 'address1',
    auth: 'auth1i0',
    kind: 'htlc',
    tick: 'tap',
    amt: '10',
    remaining: '10',
    claim: 'address2',
    refund: 'address1',
    condition: { type: 'hashlock', hash: '0'.repeat(64) },
    refund_after: 150,
    data: null,
    control: certifiedControlPolicy(),
    blck: 123,
    tx: 'tx1',
    vo: 0,
    val: '0',
    ins: 'cert-locki0',
    num: 1,
    ts: 1700000000
  };
}

function certifiedLockConsumeRecord() {
  return {
    lock: 'cert-locki0:0',
    action: 'claim',
    kind: 'htlc',
    owner: 'address1',
    target: 'address2',
    tick: 'tap',
    amt: '10',
    cert: {
      v: 1,
      policy: 'policy1',
      action: 'claim',
      target: 'cert-locki0:0',
      payload_hash: '1'.repeat(64),
      nonce: 'nonce1',
      valid_until: 149,
      signers: ['02' + '1'.repeat(64)]
    },
    blck: 124,
    tx: 'tx2',
    vo: 0,
    val: '0',
    ins: 'claimi0',
    num: 2,
    ts: 1700000001
  };
}

function certifiedControlPolicy() {
  return {
    type: 'cert',
    id: 'policy1',
    threshold: 1,
    signers: ['02' + '1'.repeat(64)],
    scope: ['claim', 'refund'],
    expires: 200,
    rules: { terminal_refund_after: 190 },
    hash: '2'.repeat(64)
  };
}

async function injectJson(rest, url) {
  const response = await rest.fastify.inject({ method: 'GET', url });
  assert.equal(response.statusCode, 200, response.body);
  return JSON.parse(response.body);
}

async function socketGet(socket, func, args) {
  const call_id = `${func}-${Math.random()}`;
  const responsePromise = once(socket, 'response');
  socket.emit('get', { call_id, func, args });
  const [response] = await responsePromise;
  assert.equal(response.error, '');
  assert.equal(response.call_id, call_id);
  return { result: response.result };
}

function stateDigest(rows) {
  const hasher = createHash('sha256');
  for (const row of rows) {
    digestPair(hasher, row.key, row.value);
  }
  return {
    state_digest: hasher.digest('hex'),
    row_count: rows.length
  };
}

function digestPair(hasher, key, value) {
  const keyBytes = Buffer.from(key);
  const valueBytes = Buffer.from(value);
  const length = Buffer.allocUnsafe(8);
  length.writeBigUInt64BE(BigInt(keyBytes.length));
  hasher.update(length);
  hasher.update(keyBytes);
  length.writeBigUInt64BE(BigInt(valueBytes.length));
  hasher.update(length);
  hasher.update(valueBytes);
}
