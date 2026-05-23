import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { OrdTapExportClient } from '../src/export-client.mjs';
import {
  assertLoopbackTcpEndpoint,
  createExportRequest,
  parseExportEndpoint
} from '../src/transport.mjs';

test('transport parses TCP, Unix socket, and Windows named pipe endpoints', () => {
  assert.deepEqual(parseExportEndpoint('tcp://127.0.0.1:5555'), {
    kind: 'http',
    baseUrl: 'http://127.0.0.1:5555'
  });
  assert.deepEqual(parseExportEndpoint('http+unix:///tmp/ord-tap-export.sock'), {
    kind: 'socket',
    socketPath: '/tmp/ord-tap-export.sock'
  });
  assert.deepEqual(parseExportEndpoint('unix:///tmp/ord-tap-export.sock'), {
    kind: 'socket',
    socketPath: '/tmp/ord-tap-export.sock'
  });
  assert.deepEqual(parseExportEndpoint('npipe://./pipe/ord-tap-export-mainnet'), {
    kind: 'socket',
    socketPath: '\\\\.\\pipe\\ord-tap-export-mainnet'
  });
  assert.deepEqual(parseExportEndpoint('npipe:\\\\.\\pipe\\ord-tap-export-mainnet'), {
    kind: 'socket',
    socketPath: '\\\\.\\pipe\\ord-tap-export-mainnet'
  });
});

test('transport rejects non-loopback TCP endpoints for production export', () => {
  assert.doesNotThrow(() => assertLoopbackTcpEndpoint('http://127.0.0.1:5555'));
  assert.doesNotThrow(() => assertLoopbackTcpEndpoint('http://localhost:5555'));
  assert.throws(
    () => assertLoopbackTcpEndpoint('http://192.0.2.10:5555'),
    /loopback-only/
  );
});

test('export client can request over a Unix socket endpoint', async (t) => {
  if (process.platform === 'win32') {
    t.skip('Unix socket test is not meaningful on Windows');
    return;
  }

  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-socket-'));
  const socketPath = path.join(dir, 'export.sock');
  const seen = [];
  const server = http.createServer((req, res) => {
    seen.push({
      url: req.url,
      consumer: req.headers['x-tap-export-consumer'],
      token: req.headers['x-tap-export-token']
    });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({
      network: 'regtest',
      export_protocol: 'tap-writer-ordtap-v1',
      watermark: 10
    }));
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, resolve);
  });

  try {
    const client = new OrdTapExportClient({
      baseUrl: `unix://${socketPath}`,
      token: 'secret',
      consumerId: 'mirror-regtest-1'
    });

    assert.deepEqual(await client.hello(), {
      network: 'regtest',
      export_protocol: 'tap-writer-ordtap-v1',
      watermark: 10
    });
    assert.equal(seen[0].url, '/r/tap/export/hello');
    assert.equal(seen[0].consumer, 'mirror-regtest-1');
    assert.equal(seen[0].token, 'secret');
  } finally {
    await new Promise(resolve => server.close(resolve));
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test('socket request adapter fails closed on non-2xx responses', async (t) => {
  if (process.platform === 'win32') {
    t.skip('Unix socket test is not meaningful on Windows');
    return;
  }

  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-socket-'));
  const socketPath = path.join(dir, 'export.sock');
  const server = http.createServer((_req, res) => {
    res.writeHead(401, { 'content-type': 'text/plain' });
    res.end('bad token');
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, resolve);
  });

  try {
    const request = createExportRequest({ baseUrl: `http+unix://${socketPath}` });
    const response = await request('/r/tap/export/hello', {});
    assert.equal(response.ok, false);
    assert.equal(response.status, 401);
    assert.equal(await response.text(), 'bad token');
  } finally {
    await new Promise(resolve => server.close(resolve));
    await fs.rm(dir, { recursive: true, force: true });
  }
});
