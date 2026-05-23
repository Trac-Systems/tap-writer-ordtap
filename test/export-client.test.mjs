import test from 'node:test';
import assert from 'node:assert/strict';
import { OrdTapExportClient } from '../src/export-client.mjs';

test('export client requires explicit consumer id', () => {
  assert.throws(
    () => new OrdTapExportClient({
      baseUrl: 'http://127.0.0.1:5555',
      token: 'secret',
      fetchImpl: async () => ({ ok: true })
    }),
    /consumerId is required/
  );
});

test('export client sends token header and parses json', async () => {
  const seen = [];
  const client = new OrdTapExportClient({
    baseUrl: 'http://127.0.0.1:5555/',
    token: 'secret',
    consumerId: 'mirror-mainnet-1',
    fetchImpl: async (url, options) => {
      seen.push({
        url,
        consumer: options.headers['x-tap-export-consumer'],
        token: options.headers['x-tap-export-token']
      });
      return {
        ok: true,
        async json() {
          return { ok: true };
        }
      };
    }
  });

  assert.deepEqual(await client.hello(), { ok: true });
  assert.deepEqual(await client.snapshotOpen(), { ok: true });
  assert.deepEqual(
    await client.snapshotRead({ snapshotId: 'snap-1', afterKey: 'a', limitRows: 10, limitBytes: 1000 }),
    { ok: true }
  );
  assert.deepEqual(await client.snapshotClose({ snapshotId: 'snap-1' }), { ok: true });
  assert.deepEqual(await client.stateDigest(), { ok: true });
  assert.deepEqual(await client.retention(), { ok: true });
  assert.deepEqual(await client.reorgs({ limit: 7 }), { ok: true });
  assert.deepEqual(await client.blockDigest({ height: 123 }), { ok: true });
  assert.equal(seen[0].url, 'http://127.0.0.1:5555/r/tap/export/hello');
  assert.equal(seen[0].consumer, 'mirror-mainnet-1');
  assert.equal(seen[0].token, 'secret');
  assert.equal(seen[1].url, 'http://127.0.0.1:5555/r/tap/export/snapshot-open');
  assert.equal(
    seen[2].url,
    'http://127.0.0.1:5555/r/tap/export/snapshot-read?snapshot_id=snap-1&after_key=a&limit_rows=10&limit_bytes=1000'
  );
  assert.equal(seen[3].url, 'http://127.0.0.1:5555/r/tap/export/snapshot-close?snapshot_id=snap-1');
  assert.equal(seen[4].url, 'http://127.0.0.1:5555/r/tap/export/state-digest');
  assert.equal(seen[5].url, 'http://127.0.0.1:5555/r/tap/export/retention');
  assert.equal(seen[6].url, 'http://127.0.0.1:5555/r/tap/export/reorgs?limit=7');
  assert.equal(seen[7].url, 'http://127.0.0.1:5555/r/tap/export/block-digest/123');
});

test('export client fails closed on non-2xx response', async () => {
  const client = new OrdTapExportClient({
    baseUrl: 'http://127.0.0.1:5555',
    token: 'secret',
    consumerId: 'mirror-mainnet-1',
    fetchImpl: async () => ({
      ok: false,
      status: 401,
      async text() {
        return 'bad token';
      }
    })
  });

  await assert.rejects(() => client.hello(), /401 bad token/);
});
