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
    { key: 'b/address1/"tap"', value: '100' },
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

  const tap = new TapProtocol({ bee: mirror.bee });
  assert.equal(await tap.getCurrentBlock(), 123);
  assert.equal(await tap.getDeploymentsLength(), 1);
  assert.deepEqual(await tap.getDeployments(0, 10), [{ tick: 'tap', dec: 8 }]);
  assert.equal(await tap.getBalance('address1', 'tap'), '100');
  assert.deepEqual(await tap.getLock('cert-locki0:0'), certifiedLockRecord());
  assert.deepEqual(await tap.getLockConsume('cert-locki0:0'), certifiedLockConsumeRecord());

  await mirror.close();
  await fs.rm(dir, { recursive: true, force: true });
});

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
