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

test('tap-reader REST inventory has identical output on classic and ord-tap mirrored feeds', async () => {
  const fixture = await openParityFixture();
  const RestModule = (await import('../../tap-reader/src/RestModule.mjs')).default;
  const classicRest = new RestModule({
    blockDownloader: null,
    tapProtocol: new TapProtocol({ bee: fixture.classicBee })
  });
  const mirrorRest = new RestModule({
    blockDownloader: null,
    tapProtocol: new TapProtocol({ bee: fixture.mirror.bee })
  });

  try {
    await classicRest.fastify.ready();
    await mirrorRest.fastify.ready();

    const source = await fs.readFile('../tap-reader/src/RestModule.mjs', 'utf8');
    const routes = restRoutes(source);
    assert.ok(routes.length > 100, `unexpected REST inventory size: ${routes.length}`);

    for (const route of routes) {
      const url = sampleRestUrl(route);
      const classic = await classicRest.fastify.inject({ method: 'GET', url });
      const mirror = await mirrorRest.fastify.inject({ method: 'GET', url });
      assert.equal(mirror.statusCode, classic.statusCode, `${route} status mismatch`);
      assert.equal(mirror.body, classic.body, `${route} body mismatch`);
    }
  } finally {
    await classicRest.fastify.close();
    await mirrorRest.fastify.close();
    await fixture.close();
  }
});

test('tap-reader WebSocket inventory has identical output on classic and ord-tap mirrored feeds', async () => {
  const fixture = await openParityFixture();
  const WebsocketModule = (await import('../../tap-reader/src/WebsocketModule.mjs')).default;
  const originalLog = console.log;
  console.log = () => {};
  const classicWs = new WebsocketModule({
    tapProtocol: new TapProtocol({ bee: fixture.classicBee })
  });
  const mirrorWs = new WebsocketModule({
    tapProtocol: new TapProtocol({ bee: fixture.mirror.bee })
  });

  let classicSocket = null;
  let mirrorSocket = null;
  try {
    classicSocket = await connectSocket(classicWs);
    mirrorSocket = await connectSocket(mirrorWs);

    const source = await fs.readFile('../tap-reader/src/WebsocketModule.mjs', 'utf8');
    const commands = websocketCommands(source);
    assert.ok(commands.size > 80, `unexpected WebSocket inventory size: ${commands.size}`);

    for (const [func, arity] of commands) {
      const args = sampleArgs(func, arity);
      const classic = await socketGetOrError(classicSocket, func, args);
      const mirror = await socketGetOrError(mirrorSocket, func, args);
      assert.deepEqual(mirror, classic, `${func} WebSocket mismatch`);
    }
  } finally {
    if (classicSocket) classicSocket.close();
    if (mirrorSocket) mirrorSocket.close();
    console.log = originalLog;
    await new Promise(resolve => classicWs.io.close(resolve));
    await new Promise(resolve => mirrorWs.io.close(resolve));
    await fixture.close();
  }
});

async function openParityFixture() {
  const classicDir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-classic-parity-'));
  const mirrorDir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-parity-'));
  const sourceRows = readerRows();
  const classicRows = [
    ...sourceRows,
    { key: 'block', value: '123' }
  ];

  const classicStore = new Corestore(classicDir);
  const classicCore = classicStore.get({ name: 'trac-tap' });
  await classicCore.ready();
  const classicBee = new Hyperbee(classicCore, {
    keyEncoding: 'utf-8',
    valueEncoding: 'utf-8'
  });
  await classicBee.ready();
  for (const row of classicRows) {
    await classicBee.put(row.key, row.value);
  }

  const source = stateDigest(sourceRows);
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
        : { source_height: 124, rows: sourceRows, next_key: sourceRows[sourceRows.length - 1].key };
    }
  };
  const mirror = new TapWriterOrdTapMirror({
    client,
    storage: mirrorDir,
    expectedNetwork: 'regtest',
    swarm: false,
    logger: { log() {} }
  });

  await mirror.open();
  await mirror.bootstrapSnapshot();

  return {
    classicBee,
    mirror,
    async close() {
      await classicStore.close();
      await mirror.close();
      await fs.rm(classicDir, { recursive: true, force: true });
      await fs.rm(mirrorDir, { recursive: true, force: true });
    }
  };
}

function readerRows() {
  return [
    { key: 'dl', value: '1' },
    { key: 'dli/0', value: 'tap' },
    { key: 'd/"tap"', value: JSON.stringify({ tick: 'tap', dec: 8 }) },
    { key: 'dc/"tap"', value: '900' },
    { key: 'b/address1/"tap"', value: '100' },
    { key: 't/address1/"tap"', value: '7' },
    { key: 'atl/address1', value: '1' },
    { key: 'atli/address1/0', value: 'tap' },
    { key: 'h/"tap"', value: '1' },
    { key: 'hi/"tap"/0', value: 'address1' },
    { key: 'dmt-ell', value: '1' },
    { key: 'dmt-elli/0', value: 'element1' },
    { key: 'dmt-el/"element1"', value: JSON.stringify({ element: 'element1', pattern: 'a' }) },
    { key: 'al', value: '1' },
    { key: 'ali/0', value: JSON.stringify({ id: 'acc1' }) },
    { key: 'al/address1', value: '1' },
    { key: 'ali/address1/0', value: JSON.stringify({ id: 'acc1' }) },
    { key: 'a/00i0', value: JSON.stringify({ id: 'acc1' }) },
    { key: 'sfstrl', value: '1' },
    { key: 'sfstrli/0', value: JSON.stringify({ tick: 'tap', amt: '1' }) }
  ];
}

function restRoutes(source) {
  return [...new Set([...source.matchAll(/fastify\.get\(\s*["']([^"']+)["']/g)].map(match => match[1]))];
}

function sampleRestUrl(route) {
  const path = route.replace(/:([A-Za-z0-9_]+)/g, (_match, name) => encodeURIComponent(sampleFor(name)));
  return `${path}?offset=0&max=10`;
}

function sampleFor(name) {
  const lower = name.toLowerCase();
  if (lower.includes('address')) return 'address1';
  if (lower.includes('ticker') || lower.includes('tick')) return 'tap';
  if (lower.includes('inscription')) return '00i0';
  if (lower.includes('transaction') || lower.includes('tx')) return 'tx1';
  if (lower.includes('authority')) return 'authority1';
  if (lower.includes('pool')) return 'pool1';
  if (lower.includes('position')) return 'position1';
  if (lower.includes('obligation')) return 'obligation1';
  if (lower.includes('lock')) return 'lock1';
  if (lower.includes('auth')) return 'auth1';
  if (lower.includes('nonce')) return 'nonce1';
  if (lower.includes('kind')) return 'htlc';
  if (lower.includes('source') || lower.includes('target') || lower.includes('side')) return 'side1';
  if (lower.includes('asset')) return 'tap';
  if (lower.includes('context')) return 'context1';
  if (lower.includes('claim')) return 'claim1';
  if (lower.includes('id')) return 'id1';
  if (lower.includes('hash')) return 'hash1';
  if (lower.includes('height') || lower.includes('block') || lower.includes('offset') || lower.includes('max')) return '1';
  return 'sample';
}

function websocketCommands(source) {
  const commands = new Map();
  const matches = [...source.matchAll(/case\s+"([^"]+)":/g)];
  for (let i = 0; i < matches.length; i += 1) {
    const func = matches[i][1];
    const start = matches[i].index;
    const end = i + 1 < matches.length ? matches[i + 1].index : source.length;
    const body = source.slice(start, end);
    const arity = body.match(/cmd\.args\.length\s*!=\s*(\d+)/)?.[1];
    if (arity !== undefined && !commands.has(func)) {
      commands.set(func, Number(arity));
    }
  }
  return commands;
}

function sampleArgs(func, count) {
  if (count === 0) return [];
  if (func.includes('Length') && count === 1) return [sampleFor(func)];
  if (count >= 2 && !func.includes('Length')) {
    const args = Array.from({ length: count }, (_value, index) => sampleFor(`${func}-${index}`));
    args[count - 2] = 0;
    args[count - 1] = 10;
    return args;
  }
  return Array.from({ length: count }, (_value, index) => sampleFor(`${func}-${index}`));
}

async function connectSocket(ws) {
  if (!ws.io.httpServer.listening) await once(ws.io.httpServer, 'listening');
  const { port } = ws.io.httpServer.address();
  const socket = io(`http://127.0.0.1:${port}`, {
    reconnection: false,
    transports: ['websocket']
  });
  await once(socket, 'connect');
  return socket;
}

async function socketGetOrError(socket, func, args) {
  const call_id = `${func}-${Math.random()}`;
  const result = await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error(`${func} timed out`));
    }, 2000);
    const onResponse = response => {
      if (response.call_id !== call_id) return;
      cleanup();
      resolve({
        type: 'response',
        error: response.error,
        func: response.func,
        args: response.args,
        result: response.result
      });
    };
    const onError = response => {
      if (response.cmd?.call_id !== call_id) return;
      cleanup();
      resolve({
        type: 'error',
        error: response.error,
        func: response.cmd?.func,
        args: response.cmd?.args
      });
    };
    function cleanup() {
      clearTimeout(timeout);
      socket.off('response', onResponse);
      socket.off('error', onError);
    }
    socket.on('response', onResponse);
    socket.on('error', onError);
    socket.emit('get', { call_id, func, args });
  });
  return result;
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
