import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { createHash } from 'node:crypto';
import TapProtocol from '../../tap-reader/src/TapProtocol.mjs';
import { TapWriterOrdTapMirror } from '../src/mirror.mjs';

test('unchanged tap-reader TapProtocol reads mirrored writer shape', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'tap-writer-ordtap-reader-'));
  const rows = [
    { key: 'dl', value: '1' },
    { key: 'dli/0', value: 'tap' },
    { key: 'd/"tap"', value: JSON.stringify({ tick: 'tap', dec: 8 }) },
    { key: 'b/address1/"tap"', value: '100' }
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

  const tap = new TapProtocol({ bee: mirror.bee });
  assert.equal(await tap.getCurrentBlock(), 123);
  assert.equal(await tap.getDeploymentsLength(), 1);
  assert.deepEqual(await tap.getDeployments(0, 10), [{ tick: 'tap', dec: 8 }]);
  assert.equal(await tap.getBalance('address1', 'tap'), '100');

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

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
