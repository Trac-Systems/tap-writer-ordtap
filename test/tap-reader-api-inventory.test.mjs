import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { once } from 'node:events';
import { io } from 'socket.io-client';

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

test('unchanged tap-reader REST inventory is callable without writer-mode changes', async () => {
  const source = await fs.readFile('../tap-reader/src/RestModule.mjs', 'utf8');
  const routes = [...new Set([...source.matchAll(/fastify\.get\(\s*["']([^"']+)["']/g)].map(match => match[1]))];
  assert.ok(routes.length > 100, `unexpected REST inventory size: ${routes.length}`);

  const RestModule = (await import('../../tap-reader/src/RestModule.mjs')).default;
  const rest = new RestModule({
    blockDownloader: { progress: 100 },
    tapProtocol: fakeTapProtocol()
  });

  try {
    await rest.fastify.ready();
    for (const route of routes) {
      const url = sampleRestUrl(route);
      const response = await rest.fastify.inject({ method: 'GET', url });
      assert.notEqual(response.statusCode, 404, `${route} was not registered`);
      assert.notEqual(response.statusCode, 500, `${route} failed with ${response.body}`);
    }
  } finally {
    await rest.fastify.close();
  }
});

test('unchanged tap-reader WebSocket command inventory is callable without writer-mode changes', async () => {
  const source = await fs.readFile('../tap-reader/src/WebsocketModule.mjs', 'utf8');
  const commands = websocketCommands(source);
  assert.ok(commands.size > 80, `unexpected WebSocket inventory size: ${commands.size}`);

  const WebsocketModule = (await import('../../tap-reader/src/WebsocketModule.mjs')).default;
  const originalLog = console.log;
  console.log = () => {};
  const ws = new WebsocketModule({ tapProtocol: fakeTapProtocol() });

  try {
    if (!ws.io.httpServer.listening) await once(ws.io.httpServer, 'listening');
    const { port } = ws.io.httpServer.address();
    const socket = io(`http://127.0.0.1:${port}`, {
      reconnection: false,
      transports: ['websocket']
    });
    await once(socket, 'connect');

    for (const [func, arity] of commands) {
      const response = await socketGet(socket, func, sampleArgs(arity));
      assert.equal(response.error, '', `${func} returned ${response.error}`);
      assert.equal(response.func, func);
    }

    socket.close();
  } finally {
    console.log = originalLog;
    await new Promise(resolve => ws.io.close(resolve));
  }
});

function fakeTapProtocol() {
  return new Proxy(
    {},
    {
      get(_target, property) {
        if (property === 'then') return undefined;
        return async (...args) => fakeTapResult(String(property), args);
      }
    }
  );
}

function fakeTapResult(method, args) {
  if (method.endsWith('Length') || method === 'getCurrentBlock') return 1;
  if (
    method.includes('List') ||
    method.includes('Holders') ||
    method.includes('Deployments') ||
    (method.includes('Tokens') && !method.includes('TokensLeft') && !method.includes('WithBalance')) ||
    method.includes('Auths') ||
    method.includes('Authorities') ||
    method.includes('Pools') ||
    method.includes('Positions') ||
    method.includes('Events') ||
    method.includes('Claims') ||
    method.includes('Refunds') ||
    method.includes('Withdrawals') ||
    method.includes('Contributions') ||
    method.includes('Cancels') ||
    method.includes('Resolutions')
  ) {
    return [];
  }
  if (
    method.includes('Balance') ||
    method.includes('Transferable') ||
    method.includes('TokensLeft') ||
    method.includes('Amount')
  ) {
    return '0';
  }
  if (method.startsWith('is') || method.includes('Exists') || method.includes('Cancelled')) {
    return false;
  }
  return { method, args };
}

function sampleRestUrl(route) {
  return route.replace(/:([A-Za-z0-9_]+)/g, (_match, name) => encodeURIComponent(sampleFor(name)));
}

function sampleFor(name) {
  const lower = name.toLowerCase();
  if (lower.includes('address')) return 'address1';
  if (lower.includes('ticker') || lower.includes('tick')) return 'tap';
  if (lower.includes('inscription')) return '00i0';
  if (lower.includes('transaction') || lower.includes('tx')) return 'tx1';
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

function sampleArgs(count) {
  return Array.from({ length: count }, (_value, index) => {
    if (index === count - 2 || index === count - 1) return 1;
    return index === 0 ? 'address1' : 'tap';
  });
}

async function socketGet(socket, func, args) {
  const call_id = `${func}-${Math.random()}`;
  const responsePromise = once(socket, 'response');
  socket.emit('get', { call_id, func, args });
  const [response] = await responsePromise;
  assert.equal(response.call_id, call_id);
  return response;
}
