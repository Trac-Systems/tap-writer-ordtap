import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { once } from 'node:events';
import { createHash } from 'node:crypto';
import Corestore from 'corestore';
import Hyperbee from 'hyperbee';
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

test('snapshot writes rows and block marker without swarm', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    { key: 'b/address/tap', value: '100' },
    { key: 'd/tap', value: '{"tick":"tap"}' }
  ];
  const client = {
    async hello() {
      return retentionStatus({ watermark: 123 });
    },
    async stateDigest() {
      return { source_height: 124, ...stateDigest(rows) };
    },
    async snapshot({ afterKey }) {
      if (!afterKey) {
        return {
          source_height: 124,
          rows,
          next_key: 'd/tap'
        };
      }
      return { source_height: 124, rows: [], next_key: null };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();

  assert.equal((await mirror.bee.get('b/address/tap')).value, '100');
  assert.equal((await mirror.bee.get('d/tap')).value, '{"tick":"tap"}');
  assert.equal((await mirror.bee.get('block')).value, '123');
  assert.equal((await mirror.bee.get('mirror/last-public-block')).value, '123');
  assert.equal((await mirror.bee.get('mirror/rolling-state-row-count')).value, '2');
  assert.equal((await mirror.bee.get('mirror/rolling-state-block')).value, '123');
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '124');
  assert.equal((await mirror.bee.get('mirror/last-delta-sequence')).value, '0');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('snapshot uses open/read/close with resumable page cursors', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    { key: 'a', value: '1' },
    { key: 'b', value: '2' }
  ];
  const source = stateDigest(rows);
  const reads = [];
  let closed = false;
  const client = {
    async snapshotOpen() {
      return {
        snapshot_id: '124:snapshot',
        source_height: 124,
        row_count: source.row_count,
        state_digest: source.state_digest
      };
    },
    async snapshotRead(args) {
      reads.push(args);
      if (!args.afterKey) {
        return {
          snapshot_id: '124:snapshot',
          source_height: 124,
          rows: [rows[0]],
          next_key: 'a'
        };
      }
      if (args.afterKey === 'a') {
        return {
            snapshot_id: '124:snapshot',
            source_height: 124,
            rows: [rows[1]],
            next_key: 'b'
          };
      }
      return {
        snapshot_id: '124:snapshot',
        source_height: 124,
        rows: [],
        next_key: null
      };
    },
    async snapshotClose({ snapshotId }) {
      closed = snapshotId === '124:snapshot';
    },
    async stateDigest() {
      return { source_height: 124, ...source };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    snapshotLimit: 1,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();

  assert.equal(reads.length, 3);
  assert.equal(reads[0].snapshotId, '124:snapshot');
  assert.equal(reads[1].afterKey, 'a');
  assert.equal(closed, true);
  assert.equal((await mirror.bee.get('a')).value, '1');
  assert.equal((await mirror.bee.get('b')).value, '2');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('empty source snapshot follows from block zero for rolling verification', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const block0Rows = [
    delta({ height: 0, sequence: 0, op: 'put', key: 'hdr/0', value: '{"bits":1}', block_hash: '00000000' })
  ];
  const block0State = rollingState([{ key: 'hdr/0', value: '{"bits":1}' }]);
  const client = {
    async hello() {
      return retentionStatus({ watermark: 0 });
    },
    async retention() {
      return retentionStatus({
        watermark: 0,
        export_enabled_from_height: 0,
        export_coverage_tip: 0,
        rolling_enabled_from_height: 0,
        rolling_state_tip: 0,
        rolling_state_row_count: block0State.rowCount,
        rolling_state_digest: block0State.digest
      });
    },
    async stateDigest() {
      return { source_height: 0, ...stateDigest([]) };
    },
    async snapshot({ afterKey }) {
      return afterKey
        ? { source_height: 0, rows: [], next_key: null }
        : { source_height: 0, rows: [], next_key: null };
    },
    async deltas({ fromBlock, fromSequence }) {
      assert.equal(fromBlock, 0);
      assert.equal(fromSequence, 0);
      return { rows: block0Rows, next: [0, 1] };
    },
    async blockDigest({ height }) {
      assert.equal(height, 0);
      return blockDigest(0, block0Rows, '00000000', null, block0State);
    }
  };

  const logs = [];
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    verifyRollingState: true,
    logger: { log(message) { logs.push(message); } }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();
  assert.equal(await mirror.currentBlock(), null);
  assert.equal(mirror.lastDeltaBlock, 0);
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '0');
  assert.equal(await mirror.bee.get('block'), null);

  await mirror.followOnce();
  assert.equal(await mirror.currentBlock(), 0);
  assert.equal((await mirror.bee.get('hdr/0')).value, '{"bits":1}');
  assert.equal((await mirror.bee.get('mirror/rolling-state-digest')).value, block0State.digest);
  assert.equal((await mirror.bee.get('mirror/rolling-state-row-count')).value, '1');
  assert(logs.includes('snapshot complete before first ord-tap block'));

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('fresh mainnet mirror waits at TAP bitmap start instead of replaying from genesis', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let snapshotRequested = false;
  let blockDigestRequested = false;
  const client = {
    async hello() {
      return { network: 'mainnet', export_protocol: 'tap-writer-ordtap-v1', watermark: 769999 };
    },
    async retention() {
      return retentionStatus({
        watermark: 769999,
        export_enabled_from_height: 0,
        export_coverage_tip: null
      });
    },
    async stateDigest() {
      return { source_height: 770000, ...stateDigest([]) };
    },
    async snapshot() {
      snapshotRequested = true;
      return { source_height: 770000, rows: [], next_key: null };
    },
    async deltas({ fromBlock, fromSequence }) {
      assert.equal(fromBlock, 779832);
      assert.equal(fromSequence, 0);
      return { rows: [], next: null };
    },
    async blockDigest() {
      blockDigestRequested = true;
      return blockDigest(779832, [], 'hash-779832');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    startBlock: 779832,
    expectedNetwork: 'mainnet',
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();
  assert.equal(snapshotRequested, false);
  assert.equal(await mirror.currentBlock(), null);
  assert.equal(mirror.lastDeltaBlock, 779832);
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '779832');
  assert.equal((await mirror.bee.get('mirror/start-block')).value, '779832');

  assert.equal(await mirror.followOnce(), 0);
  assert.equal(blockDigestRequested, false);
  assert.equal(await mirror.currentBlock(), null);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('open rejects unexpected source network', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const mirror = new TapWriterOrdTapMirror({
    client: {
      async hello() {
        return { network: 'regtest', export_protocol: 'tap-writer-ordtap-v1' };
      }
    },
    storage: dir,
    expectedNetwork: 'mainnet',
    swarm: false,
    logger: { log() {} }
  });

  await assert.rejects(() => mirror.open(), /network mismatch/);
  await mirror.close().catch(() => {});
  await fs.rm(dir, { recursive: true, force: true });
});

test('mirrored feed replicates to a fresh sparse Hypercore reader consumed by tap-reader', async () => {
  const writerDir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-writer-'));
  const readerDir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-reader-'));
  const rows = [
    { key: 'd/"tap"', value: '{"tick":"tap"}' },
    { key: 'dc/"tap"', value: '950' },
    { key: 'b/address/"tap"', value: '50' }
  ];
  const client = {
    async stateDigest() {
      return { source_height: 124, ...stateDigest(rows) };
    },
    async snapshot({ afterKey }) {
      return afterKey
        ? { source_height: 124, rows: [], next_key: null }
        : { source_height: 124, rows, next_key: rows[rows.length - 1].key };
    }
  };
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: writerDir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();

  const readerStore = new Corestore(readerDir);
  const readerCore = readerStore.get({ key: mirror.core.key });
  await readerCore.ready();
  const writerStream = mirror.core.replicate(true);
  const readerStream = readerCore.replicate(false);
  writerStream.pipe(readerStream).pipe(writerStream);

  await readerCore.update({ wait: true });
  await readerCore.download({ start: 0, end: mirror.core.length }).done();
  const readerBee = new Hyperbee(readerCore, {
    keyEncoding: 'utf-8',
    valueEncoding: 'utf-8'
  });
  await readerBee.ready();

  assert.equal((await readerBee.get('block')).value, '123');
  assert.equal((await readerBee.get('d/"tap"')).value, '{"tick":"tap"}');
  assert.equal((await readerBee.get('dc/"tap"')).value, '950');
  assert.equal((await readerBee.get('b/address/"tap"')).value, '50');
  const tapProtocol = new TapProtocol({ bee: readerBee });
  assert.equal(await tapProtocol.getCurrentBlock(), 123);
  assert.deepEqual(await tapProtocol.getDeployment('tap'), { tick: 'tap' });
  assert.equal(await tapProtocol.getMintTokensLeft('tap'), '950');
  assert.equal(await tapProtocol.getBalance('address', 'tap'), '50');

  const RestModule = (await import('../../tap-reader/src/RestModule.mjs')).default;
  const rest = new RestModule({ tapProtocol, blockDownloader: null });
  await rest.fastify.ready();
  assert.deepEqual(await injectJson(rest, '/getCurrentBlock'), { result: 123 });
  assert.deepEqual(await injectJson(rest, '/getDeployment/tap'), { result: { tick: 'tap' } });
  assert.deepEqual(await injectJson(rest, '/getMintTokensLeft/tap'), { result: '950' });
  assert.deepEqual(await injectJson(rest, '/getBalance/address/tap'), { result: '50' });

  const WebsocketModule = (await import('../../tap-reader/src/WebsocketModule.mjs')).default;
  const originalLog = console.log;
  console.log = () => {};
  const ws = new WebsocketModule({ tapProtocol });
  let socket = null;
  try {
    if (!ws.io.httpServer.listening) await once(ws.io.httpServer, 'listening');
    const { port } = ws.io.httpServer.address();
    socket = io(`http://127.0.0.1:${port}`, {
      reconnection: false,
      transports: ['websocket']
    });
    await once(socket, 'connect');
    assert.deepEqual(await socketGet(socket, 'currentBlock', []), { result: 123 });
    assert.deepEqual(await socketGet(socket, 'deployment', ['tap']), { result: { tick: 'tap' } });
    assert.deepEqual(await socketGet(socket, 'mintTokensLeft', ['tap']), { result: '950' });
    assert.deepEqual(await socketGet(socket, 'balance', ['address', 'tap']), { result: '50' });
  } finally {
    if (socket) socket.close();
    console.log = originalLog;
    await new Promise(resolve => ws.io.close(resolve));
    await rest.fastify.close();
  }

  writerStream.destroy();
  readerStream.destroy();
  await readerStore.close();
  await mirror.close();
  await fs.rm(writerDir, { recursive: true, force: true });
  await fs.rm(readerDir, { recursive: true, force: true });
});

test('open rejects source identity changes on existing mirror state', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const first = new TapWriterOrdTapMirror({
    client: {
      async hello() {
        return { network: 'regtest', export_protocol: 'tap-writer-ordtap-v1' };
      }
    },
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });
  await first.open();
  await first.close();

  const second = new TapWriterOrdTapMirror({
    client: {
      async hello() {
        return { network: 'mainnet', export_protocol: 'tap-writer-ordtap-v1' };
      }
    },
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await assert.rejects(() => second.open(), /network changed/);
  await second.close().catch(() => {});
  await fs.rm(dir, { recursive: true, force: true });
});

test('diagnostics reports source height, mirror height, feed key, peers, and reorg state', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [{ key: 'd/"tap"', value: '{"tick":"tap"}' }];
  const source = stateDigest(rows);
  const mirror = new TapWriterOrdTapMirror({
    client: {
      async hello() {
        return {
          network: 'regtest',
          export_protocol: 'tap-writer-ordtap-v1',
          watermark: 130
        };
      },
      async retention() {
        return retentionStatus({ watermark: 130 });
      },
      async stateDigest() {
        return { source_height: 124, ...source };
      },
      async snapshot({ afterKey }) {
        return afterKey
          ? { source_height: 124, rows: [], next_key: null }
          : { source_height: 124, rows, next_key: rows[rows.length - 1].key };
      }
    },
    storage: dir,
    expectedNetwork: 'regtest',
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();
  await mirror.bee.put('reorgs', JSON.stringify([111, 120]));

  const diagnostics = await mirror.diagnostics();
  assert.equal(diagnostics.sourceHeight, 130);
  assert.equal(diagnostics.mirrorHeight, 123);
  assert.equal(diagnostics.pendingDeltas, 7);
  assert.equal(diagnostics.lastReorg, 120);
  assert.match(diagnostics.feedKey, /^[0-9a-f]{64}$/);
  assert.equal(diagnostics.peerCount, 0);
  assert.equal(diagnostics.network, 'regtest');
  assert.equal(diagnostics.exportProtocol, 'tap-writer-ordtap-v1');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('follow loop emits periodic progress diagnostics', async () => {
  const logs = [];
  const mirror = new TapWriterOrdTapMirror({
    client: {},
    swarm: false,
    progressLogMs: 1,
    logger: { log(message) { logs.push(message); } }
  });
  mirror.followOnce = async () => {
    mirror.stopped = true;
    return 1;
  };
  mirror.diagnostics = async () => ({
    sourceHeight: 130,
    mirrorHeight: 123,
    pendingDeltas: 7,
    lastReorg: null,
    feedKey: 'feed-key',
    peerCount: 4,
    network: 'mainnet',
    exportProtocol: 'tap-writer-ordtap-v1'
  });

  await mirror.followForever();

  assert.deepEqual(logs, [
    'tap-writer-ordtap progress height=123 source=130 pending=7 peers=4 network=mainnet lastReorg=unknown'
  ]);
});

test('follow loop retries transient export errors without exiting', async () => {
  const logs = [];
  const mirror = new TapWriterOrdTapMirror({
    client: {},
    swarm: false,
    pollMs: 0,
    retryMs: 0,
    progressLogMs: 0,
    logger: {
      log(message) { logs.push(`log:${message}`); },
      warn(message) { logs.push(`warn:${message}`); }
    }
  });
  let attempts = 0;
  mirror.followOnce = async () => {
    attempts += 1;
    if (attempts === 1) throw new Error('request aborted');
    mirror.stopped = true;
    return 1;
  };

  await mirror.followForever();

  assert.equal(attempts, 2);
  assert.deepEqual(logs, [
    'warn:tap-writer-ordtap transient export error: request aborted; retrying in 0ms'
  ]);
});

test('follow loop still stops on parity-critical errors', async () => {
  const mirror = new TapWriterOrdTapMirror({
    client: {},
    swarm: false,
    pollMs: 0,
    retryMs: 0,
    progressLogMs: 0,
    logger: { log() {}, warn() {} }
  });
  mirror.followOnce = async () => {
    throw new Error('rolling state digest mismatch for block 124');
  };

  await assert.rejects(
    () => mirror.followForever(),
    /rolling state digest mismatch for block 124/
  );
});

test('snapshot refuses dirty target state', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const mirror = new TapWriterOrdTapMirror({
    client: {
      async snapshot() {
        throw new Error('snapshot must not be requested');
      }
    },
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bee.put('b/address/tap', 'stale');
  await assert.rejects(() => mirror.bootstrapSnapshot(), /snapshot target is not clean/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow applies puts, deletes, and advances block', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'b/address/tap', value: '200', block_hash: '00000001' }),
    delta({ height: 124, sequence: 1, op: 'del', key: 'd/tap', block_hash: '00000001' })
  ];
  const client = {
    async deltas() {
      return {
        rows,
        next: [124, 2]
      };
    },
    async blockDigest() {
      return blockDigest(124, rows, '00000001');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bee.put('d/tap', '{"tick":"tap"}');
  await seedCurrentBlock(mirror, 123);
  const written = await mirror.followOnce();

  assert.equal(written, 2);
  assert.equal((await mirror.bee.get('b/address/tap')).value, '200');
  assert.equal(await mirror.bee.get('d/tap'), null);
  assert.equal((await mirror.bee.get('block')).value, '124');
  assert.equal((await mirror.bee.get('mirror/last-public-block')).value, '124');
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '125');
  assert.equal((await mirror.bee.get('mirror/last-delta-sequence')).value, '0');
  assert.match((await mirror.bee.get('s/124')).value, /^[0-9]+$/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow applies multiple complete blocks from one page', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows124 = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-124' })
  ];
  const rows125 = [
    delta({ height: 125, sequence: 0, op: 'put', key: 'b', value: '2', block_hash: 'hash-125' })
  ];
  let deltaCalls = 0;
  const client = {
    async deltas() {
      deltaCalls += 1;
      return { rows: [...rows124, ...rows125], next: [125, 1] };
    },
    async blockDigest({ height }) {
      if (height === 124) return blockDigest(124, rows124, 'hash-124');
      if (height === 125) return blockDigest(125, rows125, 'hash-125', 'hash-124');
      throw new Error(`unexpected block digest ${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  const written = await mirror.followOnce();

  assert.equal(deltaCalls, 1);
  assert.equal(written, 2);
  assert.equal((await mirror.bee.get('a')).value, '1');
  assert.equal((await mirror.bee.get('b')).value, '2');
  assert.equal((await mirror.bee.get('block')).value, '125');
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '126');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow advances zero-delta blocks using block digests', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({ watermark: 126, earliest_retained_block: 124 });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bee.put('block', '123');
  mirror.lastDeltaBlock = 124;
  const advanced = await mirror.followOnce();

  assert.equal(advanced, 3);
  assert.equal((await mirror.bee.get('block')).value, '126');
  assert.equal((await mirror.bee.get('mirror/last-delta-block')).value, '127');
  assert.match((await mirror.bee.get('s/124')).value, /^[0-9]+$/);
  assert.match((await mirror.bee.get('s/126')).value, /^[0-9]+$/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow does not empty-catch-up beyond export coverage', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let blockDigestCalls = 0;
  const client = {
    async retention() {
      return retentionStatus({ watermark: 1, export_coverage_tip: null });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest() {
      blockDigestCalls += 1;
      return blockDigest(0, [], 'hash-0');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  assert.equal(await mirror.followOnce(), 0);
  assert.equal(await mirror.currentBlock(), null);
  assert.equal(blockDigestCalls, 0);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow does not empty-catch-up beyond rolling coverage when enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let blockDigestCalls = 0;
  const empty = rollingState([]);
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 1,
        export_coverage_tip: 1,
        rolling_enabled_from_height: 0,
        rolling_state_tip: null,
        rolling_state_row_count: empty.rowCount,
        rolling_state_digest: empty.digest
      });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest() {
      blockDigestCalls += 1;
      return blockDigest(0, [], 'hash-0', null, empty);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedRollingState(mirror, null, empty);
  assert.equal(await mirror.followOnce(), 0);
  assert.equal(await mirror.currentBlock(), null);
  assert.equal(blockDigestCalls, 0);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow advances empty blocks before the next delta block', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 126, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-126' })
  ];
  const client = {
    async deltas({ fromBlock }) {
      return fromBlock < 126 ? { rows, next: [126, 1] } : { rows, next: [126, 1] };
    },
    async blockDigest({ height }) {
      return height === 126 ? blockDigest(126, rows, 'hash-126') : blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bee.put('block', '123');
  mirror.lastDeltaBlock = 124;
  const advanced = await mirror.followOnce();
  assert.equal(advanced, 2);
  assert.equal((await mirror.bee.get('block')).value, '125');
  assert.equal(await mirror.bee.get('a'), null);

  const written = await mirror.followOnce();
  assert.equal(written, 1);
  assert.equal((await mirror.bee.get('block')).value, '126');
  assert.equal((await mirror.bee.get('a')).value, '1');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow reads a complete block split across pages before publishing', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-124' }),
    delta({ height: 124, sequence: 1, op: 'put', key: 'b', value: '2', block_hash: 'hash-124' })
  ];
  const client = {
    async deltas({ fromSequence }) {
      return fromSequence === 0
        ? { rows: [rows[0]], next: [124, 1] }
        : { rows: [rows[1]], next: [124, 2] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  const written = await mirror.followOnce();

  assert.equal(written, 2);
  assert.equal((await mirror.bee.get('a')).value, '1');
  assert.equal((await mirror.bee.get('b')).value, '2');
  assert.equal((await mirror.bee.get('block')).value, '124');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('snapshot aborts if source height changes mid-export', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let calls = 0;
  const client = {
    async stateDigest() {
      return { source_height: 10, ...stateDigest([{ key: 'a', value: '1' }]) };
    },
    async snapshot() {
      calls += 1;
      return calls === 1
        ? { source_height: 10, rows: [{ key: 'a', value: '1' }], next_key: 'a' }
        : { source_height: 11, rows: [{ key: 'b', value: '2' }], next_key: null };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    snapshotLimit: 1,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await assert.rejects(
    () => mirror.bootstrapSnapshot(),
    /source height changed/
  );

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects tampered row hashes', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async deltas() {
      return {
        rows: [
          { height: 124, sequence: 0, op: 'put', key: 'b/address/tap', value: '200', row_hash: 'bad' }
        ],
        next: [124, 1]
      };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await assert.rejects(() => mirror.followOnce(), /invalid delta row hash/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects incomplete block pages before publishing', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1' })
  ];
  const client = {
    async deltas({ fromSequence }) {
      return fromSequence === 0 ? { rows, next: [124, 1] } : { rows: [], next: null };
    },
    async blockDigest() {
      return {
        ...blockDigest(124, rows, 'hash-124'),
        delta_rows: 2
      };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await assert.rejects(() => mirror.followOnce(), /incomplete delta block 124/);
  assert.equal(await mirror.bee.get('a'), null);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects block digest mismatches before publishing', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1' })
  ];
  const client = {
    async deltas() {
      return { rows, next: [124, 1] };
    },
    async blockDigest() {
      return {
        ...blockDigest(124, rows, 'hash-124'),
        delta_digest: 'bad'
      };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await assert.rejects(() => mirror.followOnce(), /delta digest mismatch/);
  assert.equal(await mirror.bee.get('a'), null);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow verifies rolling state before publishing when enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '2', block_hash: 'hash-124' }),
    delta({ height: 124, sequence: 1, op: 'del', key: 'b', block_hash: 'hash-124' })
  ];
  const before = rollingState([{ key: 'a', value: '1' }, { key: 'b', value: 'gone' }]);
  const after = rollingState([{ key: 'a', value: '2' }]);
  const client = {
    async deltas() {
      return { rows, next: [124, 2] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124', null, after);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.bee.put('a', '1');
  await mirror.bee.put('b', 'gone');
  await seedRollingState(mirror, 123, before);
  await mirror.followOnce();

  assert.equal((await mirror.bee.get('a')).value, '2');
  assert.equal(await mirror.bee.get('b'), null);
  assert.equal((await mirror.bee.get('mirror/rolling-state-digest')).value, after.digest);
  assert.equal((await mirror.bee.get('mirror/rolling-state-row-count')).value, '1');
  assert.equal((await mirror.bee.get('mirror/rolling-state-block')).value, '124');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects rolling state mismatches before publishing', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '2', block_hash: 'hash-124' })
  ];
  const before = rollingState([{ key: 'a', value: '1' }]);
  const badAfter = rollingState([{ key: 'a', value: 'bad' }]);
  const client = {
    async deltas() {
      return { rows, next: [124, 1] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124', null, badAfter);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.bee.put('a', '1');
  await seedRollingState(mirror, 123, before);
  await assert.rejects(() => mirror.followOnce(), /rolling state digest mismatch/);
  assert.equal((await mirror.bee.get('a')).value, '1');
  assert.equal((await mirror.bee.get('block')).value, '123');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects missing rolling state fields when enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '2', block_hash: 'hash-124' })
  ];
  const before = rollingState([{ key: 'a', value: '1' }]);
  const client = {
    async deltas() {
      return { rows, next: [124, 1] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.bee.put('a', '1');
  await seedRollingState(mirror, 123, before);
  await assert.rejects(() => mirror.followOnce(), /rolling state digest missing for block 124/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow verifies full state digest at tip when enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-124' })
  ];
  const state = stateDigest([{ key: 'a', value: '1' }]);
  let checkedState = false;
  const client = {
    async retention() {
      return retentionStatus({ watermark: 124, earliest_retained_block: 0 });
    },
    async deltas() {
      return { rows, next: [124, 1] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124');
    },
    async stateDigest() {
      checkedState = true;
      return state;
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyTipState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.followOnce();
  assert.equal(checkedState, true);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects full state digest mismatch at tip when enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 124, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-124' })
  ];
  const client = {
    async retention() {
      return retentionStatus({ watermark: 124, earliest_retained_block: 0 });
    },
    async deltas() {
      return { rows, next: [124, 1] };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'hash-124');
    },
    async stateDigest() {
      return { row_count: 1, state_digest: 'bad' };
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyTipState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await assert.rejects(() => mirror.followOnce(), /tip state digest mismatch/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow truncates before publishing a changed block hash', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({
      height: 124,
      sequence: 0,
      op: 'put',
      key: 'b/address/tap',
      value: '200',
      block_hash: 'new-block'
    })
  ];
  const client = {
    async deltas() {
      return {
        rows,
        next: [124, 1]
      };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'new-block');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.bee.put('s/116', String(mirror.core.length));
  await mirror.bee.put('mirror/block-hash/124', 'old-block');
  const written = await mirror.followOnce();

  assert.equal(written, 0);
  assert.equal((await mirror.bee.get('reorgs')).value, '[124]');
  assert.equal(await mirror.bee.get('b/address/tap'), null);
  assert.equal(mirror.lastDeltaBlock, 116);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow prefers exact pre-block savepoint for post-snapshot reorgs', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({
      height: 124,
      sequence: 0,
      op: 'put',
      key: 'b/address/tap',
      value: '200',
      block_hash: 'new-block'
    })
  ];
  const client = {
    async deltas() {
      return {
        rows,
        next: [124, 1]
      };
    },
    async blockDigest() {
      return blockDigest(124, rows, 'new-block');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await mirror.bee.put('s/124', String(mirror.core.length));
  await mirror.bee.put('mirror/block-hash/124', 'old-block');
  await mirror.bee.put('b/address/tap', '100');
  const written = await mirror.followOnce();

  assert.equal(written, 0);
  assert.equal((await mirror.bee.get('reorgs')).value, '[124]');
  assert.equal(await mirror.bee.get('b/address/tap'), null);
  assert.equal((await mirror.bee.get('block')).value, '123');
  assert.equal(mirror.lastDeltaBlock, 124);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow truncates before publishing when the parent block hash changed', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({
      height: 125,
      sequence: 0,
      op: 'put',
      key: 'b/address/tap',
      value: '200',
      block_hash: 'hash-125'
    })
  ];
  const client = {
    async deltas() {
      return {
        rows,
        next: [125, 1]
      };
    },
    async blockDigest() {
      return blockDigest(125, rows, 'hash-125', 'new-parent-124');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 124);
  await mirror.bee.put('s/116', String(mirror.core.length));
  await mirror.bee.put('mirror/block-hash/124', 'old-parent-124');
  const written = await mirror.followOnce();

  assert.equal(written, 0);
  assert.equal((await mirror.bee.get('reorgs')).value, '[124]');
  assert.equal(await mirror.bee.get('b/address/tap'), null);
  assert.equal(mirror.lastDeltaBlock, 116);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('empty block catch-up truncates before publishing when the parent block hash changed', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({ watermark: 125, earliest_retained_block: 125 });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`, height === 125 ? 'new-parent-124' : null);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 124);
  await mirror.bee.put('s/116', String(mirror.core.length));
  await mirror.bee.put('mirror/block-hash/124', 'old-parent-124');
  const advanced = await mirror.followOnce();

  assert.equal(advanced, 0);
  assert.equal((await mirror.bee.get('reorgs')).value, '[124]');
  assert.equal((await mirror.bee.get('block')).value, '124');
  assert.equal(mirror.lastDeltaBlock, 116);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects retained history gaps when skipped blocks had deltas', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 300, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-300' })
  ];
  const client = {
    async retention() {
      return retentionStatus({ watermark: 300, earliest_retained_block: 300 });
    },
    async deltas() {
      return { rows, next: [300, 1] };
    },
    async blockDigest({ height }) {
      return height === 201
        ? {
            ...blockDigest(201, [], 'hash-201'),
            delta_rows: 1
          }
        : blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 200);
  await assert.rejects(() => mirror.followOnce(), /missing delta rows for block 201/);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects missing intermediate delta rows', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const rows = [
    delta({ height: 125, sequence: 0, op: 'put', key: 'a', value: '1', block_hash: 'hash-125' })
  ];
  const client = {
    async deltas() {
      return { rows, next: [125, 1] };
    },
    async blockDigest({ height }) {
      return height === 124
        ? {
            ...blockDigest(124, [], 'hash-124'),
            delta_rows: 1
          }
        : blockDigest(125, rows, 'hash-125');
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 123);
  await assert.rejects(() => mirror.followOnce(), /missing delta rows for block 124/);
  assert.equal(await mirror.bee.get('a'), null);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects existing mirrors before export coverage start', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 250,
        export_enabled_from_height: 240,
        export_coverage_tip: 250
      });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 200);
  await assert.rejects(
    () => mirror.followOnce(),
    /export delta coverage starts at block 240; mirror cursor 201 is stale/
  );
  assert.equal((await mirror.bee.get('block')).value, '200');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow treats persisted delta cursor as existing mirror state', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 250,
        export_enabled_from_height: 240,
        export_coverage_tip: 250
      });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bee.put('mirror/last-delta-block', '201');
  await mirror.bee.put('mirror/last-delta-sequence', '0');
  mirror.lastDeltaBlock = 201;
  mirror.lastDeltaSequence = 0;
  await assert.rejects(
    () => mirror.followOnce(),
    /export delta coverage starts at block 240; mirror cursor 201 is stale/
  );
  assert.equal(await mirror.bee.get('block'), null);

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects missing export coverage metadata for existing mirrors', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return { watermark: 250 };
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 249);
  await assert.rejects(
    () => mirror.followOnce(),
    /export coverage metadata missing/
  );

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects source coverage behind indexed tip', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 250,
        export_enabled_from_height: 200,
        export_coverage_tip: 249
      });
    },
    async deltas() {
      return { rows: [], next: null };
    },
    async blockDigest({ height }) {
      return blockDigest(height, [], `hash-${height}`);
    }
  };

  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 249);
  await assert.rejects(
    () => mirror.followOnce(),
    /export coverage is behind indexed tip: coverage 249, watermark 250/
  );

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects missing rolling metadata when rolling verification is enabled', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 250,
        earliest_retained_block: 200,
        export_enabled_from_height: 200,
        export_coverage_tip: 250
      });
    },
    async deltas() {
      return { rows: [], next: null };
    }
  };
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 249);
  await assert.rejects(
    () => mirror.followOnce(),
    /rolling state metadata missing/
  );

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('delta follow rejects existing rolling mirrors before rolling coverage start', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  const state = rollingState([{ key: 'a', value: '1' }]);
  const client = {
    async retention() {
      return retentionStatus({
        watermark: 250,
        earliest_retained_block: 200,
        export_enabled_from_height: 200,
        export_coverage_tip: 250,
        rolling_enabled_from_height: 240,
        rolling_state_tip: 250,
        rolling_state_row_count: state.rowCount,
        rolling_state_digest: state.digest
      });
    },
    async deltas() {
      return { rows: [], next: null };
    }
  };
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    verifyRollingState: true,
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await seedCurrentBlock(mirror, 229);
  await seedRollingState(mirror, 229, state);
  await assert.rejects(
    () => mirror.followOnce(),
    /rolling export coverage starts at block 240; mirror cursor 230 is stale/
  );

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('open resumes delta cursor from existing block marker', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let requested = null;
  const client = {
    async deltas(cursor) {
      requested = cursor;
      return { rows: [], next: null };
    }
  };

  const first = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });
  await first.open();
  await first.bee.put('block', '200');
  await first.close();

  const second = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });
  await second.open();
  await second.followOnce();

  assert.equal(requested.fromBlock, 201);
  assert.equal(requested.fromSequence, 0);

  await second.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('open prefers persisted delta cursor over block marker', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-'));
  let requested = null;
  const client = {
    async deltas(cursor) {
      requested = cursor;
      return { rows: [], next: null };
    }
  };

  const first = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });
  await first.open();
  await first.bee.put('block', '200');
  await first.bee.put('mirror/last-delta-block', '199');
  await first.bee.put('mirror/last-delta-sequence', '7');
  await first.close();

  const second = new TapWriterOrdTapMirror({
    client,
    storage: dir,
    swarm: false,
    logger: { log() {} }
  });
  await second.open();
  await second.followOnce();

  assert.equal(requested.fromBlock, 199);
  assert.equal(requested.fromSequence, 7);

  await second.close();
  await fs.rm(dir, { recursive: true, force: true });
});

function snapshotDigest(rows) {
  const hasher = createHash('sha256');
  for (const row of rows) {
    digestPair(hasher, row.key, row.value);
  }
  return {
    source_digest: hasher.digest('hex'),
    source_row_count: rows.length
  };
}

async function seedCurrentBlock(mirror, height) {
  await mirror.bee.put('block', String(height));
  mirror.lastDeltaBlock = height + 1;
  mirror.lastDeltaSequence = 0;
}

async function seedRollingState(mirror, height, state) {
  await mirror.bee.put('mirror/rolling-state-digest', state.digest);
  await mirror.bee.put('mirror/rolling-state-row-count', String(state.rowCount));
  await mirror.bee.put('mirror/rolling-state-block', String(height));
}

function stateDigest(rows) {
  const digest = snapshotDigest(rows);
  return {
    state_digest: digest.source_digest,
    row_count: digest.source_row_count
  };
}

function retentionStatus({
  watermark,
  earliest_retained_block = null,
  latest_retained_block = watermark,
  latest_sequence = null,
  delta_rows = 0,
  delta_bytes = 0,
  export_enabled_from_height = 0,
  export_coverage_tip = watermark,
  rolling_enabled_from_height = null,
  rolling_state_tip = null,
  rolling_state_row_count = null,
  rolling_state_digest = null
} = {}) {
  return {
    watermark,
    earliest_retained_block,
    latest_retained_block,
    latest_sequence,
    delta_rows,
    delta_bytes,
    export_enabled_from_height,
    export_coverage_tip,
    rolling_enabled_from_height,
    rolling_state_tip,
    rolling_state_row_count,
    rolling_state_digest
  };
}

function blockDigest(height, rows, blockHash, parentBlockHash = null, rolling = null) {
  const hasher = createHash('sha256');
  for (const row of rows) {
    hasher.update(row.row_hash);
    hasher.update('\n');
  }
  const digest = {
    height,
    block_hash: blockHash,
    parent_block_hash: parentBlockHash,
    delta_rows: rows.length,
    delta_digest: hasher.digest('hex')
  };
  if (rolling) {
    digest.rolling_state_row_count = rolling.rowCount;
    digest.rolling_state_digest = rolling.digest;
  }
  return digest;
}

function delta(row) {
  return {
    ...row,
    row_hash: createHash('sha256')
      .update(JSON.stringify([
        row.height,
        row.sequence,
        row.op,
        row.key,
        row.value ?? null
      ]))
      .digest('hex')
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

function rollingState(rows) {
  return rows.reduce(
    (state, row) => rollingApply(state, row.key, null, row.value),
    { digest: '0'.repeat(64), rowCount: 0 }
  );
}

function rollingApply(state, key, oldValue, newValue) {
  const modulo = 1n << 256n;
  let value = BigInt(`0x${state.digest}`);
  let rowCount = state.rowCount;
  if (oldValue !== null && oldValue !== undefined) {
    value = (value - rollingContribution(key, oldValue)) % modulo;
    if (value < 0n) value += modulo;
    rowCount -= 1;
  }
  if (newValue !== null && newValue !== undefined) {
    value = (value + rollingContribution(key, newValue)) % modulo;
    rowCount += 1;
  }
  return { digest: value.toString(16).padStart(64, '0'), rowCount };
}

function rollingContribution(key, value) {
  const hasher = createHash('sha256');
  digestPair(hasher, key, value);
  return BigInt(`0x${hasher.digest('hex')}`);
}
