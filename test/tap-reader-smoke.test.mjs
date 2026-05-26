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
    { key: 'lc/cert-locki0:0', value: JSON.stringify(certifiedLockConsumeRecord()) },
    ...saleRows(),
    ...perpRows()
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
  assert.deepEqual(await tap.getSaleResolutions(0, 10), [saleResolveRecord()]);
  assert.deepEqual(await tap.getSaleResolutionsByAuthority('sale-authi0:0', 0, 10), [saleResolveRecord()]);
  assert.deepEqual(await tap.getPerpPolicy('perp-main'), perpPolicy());
  assert.deepEqual(await tap.getPerpGroup('groupi0:0'), perpGroup());
  assert.deepEqual(await tap.getPerpPosition('posi0:0'), perpPosition());
  assert.deepEqual(await tap.getPerpGroupsByState('formation', 0, 10), [perpGroup()]);
  assert.deepEqual(await tap.getPerpGroupsByState('active', 0, 10), [staleIndexedPerpGroup()]);
  assert.deepEqual(await tap.getPerpGroupsByPair('tap:746170|tap:746170', 0, 10), [perpGroup()]);
  assert.deepEqual(await tap.getPerpGroupsByPairAssets({ ns: 'tap', tick: 'tap' }, { ns: 'tap', tick: 'tap' }, 0, 10), [perpGroup()]);
  assert.deepEqual(await tap.getPerpPositionsByGroup('groupi0:0', 0, 10), [perpPosition()]);
  assert.deepEqual(await tap.getPerpExternalEvidence('evidence1'), perpEvidence());
  assert.deepEqual(await tap.getPerpExternalEvidenceByGroup('groupi0:0', 0, 10), [perpEvidence()]);
  assert.deepEqual(await tap.getPerpExternalEvidenceByPosition('posi0:0', 0, 10), [perpEvidence()]);
  assert.deepEqual(await tap.getPerpExternalEvidenceByChain('eip155:31337', 0, 10), [perpEvidence()]);
  assert.deepEqual(await tap.getPerpEvidenceEventsByBlock(124, 0, 10), [perpEvidence()]);
  assert.deepEqual(await tap.getPerpClaim('posi0:0'), perpClaim());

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

function perpPolicy() {
  return {
    id: 'perp-main',
    v: '1',
    dom: 'tap-perp-policy-v1',
    net: 'bitcoin:regtest',
    seq: '1',
    hash: 'a'.repeat(64),
    signers: ['02' + '3'.repeat(64)],
    threshold: 1,
    assets: { tap: '*', ext: '*' },
    oracle: { signers: ['02' + '3'.repeat(64)], threshold: 1, rules: ['spot-vwap-v1'], max_age: '144' },
    fee: {
      mode: 'settlement-positive-payout-bps-v1',
      bps: '200',
      receiver: { tt: 'a', to: 'fee', share: '10000', rl: 'pf' },
      receivers: [{ tt: 'a', to: 'fee', share: '10000', rl: 'pf' }]
    },
    bounty: { activate: '3000', liquidate: '0', settle: '3000' },
    fallback: { type: 'last-valid-at-expiry-v1' }
  };
}

function perpGroup() {
  return {
    id: 'groupi0:0',
    policy: 'perp-main',
    ph: 'a'.repeat(64),
    gh: 'c'.repeat(64),
    state: 'formation',
    pair: { base: { ty: 'tap', tick: 'tap', tick_key: '"tap"' }, quote: { ty: 'tap', tick: 'tap', tick_key: '"tap"' } },
    collateral: { ty: 'tap', tick: 'tap', tick_key: '"tap"' }
  };
}

function perpPosition() {
  return {
    id: 'posi0:0',
    group: 'groupi0:0',
    owner: 'address1',
    side: 'long',
    tick: 'tap',
    tick_key: '"tap"',
    collateral: '100',
    state: 'formation',
    claimed: true,
    refunded: false
  };
}

function staleIndexedPerpGroup() {
  return {
    ...perpGroup(),
    id: 'active-groupi0:0',
    state: 'active'
  };
}

function perpClaim() {
  return {
    position: 'posi0:0',
    group: 'groupi0:0',
    owner: 'address1',
    target: 'address1',
    amount: '98',
    tick: 'tap',
    tick_key: '"tap"',
    blck: 124,
    tx: 'txc',
    vo: 0,
    val: '0',
    ins: 'claimi0',
    num: 5,
    ts: 1700000003
  };
}

function perpEvidence() {
  return {
    id: 'evidence1',
    v: '1',
    dom: 'tap-perp-external-evidence-v1',
    net: 'bitcoin:regtest',
    policy: 'perp-main',
    pid: 'perp-main',
    ph: 'a'.repeat(64),
    group: 'groupi0:0',
    gid: 'groupi0:0',
    gh: 'c'.repeat(64),
    purpose: 'external-lock',
    payload_hash: 'e'.repeat(64),
    state_hash: 'f'.repeat(64),
    seq: '1',
    valid_from: 120,
    valid_until: 150,
    collateral: { ty: 'ext', ns: 'eip155', cid: 'eip155:31337', ak: 'erc20', aid: '0x1', dec: '6', sym: 'USDT' },
    mode: 'evm-perp-escrow',
    surface: { kind: 'evm-perp-escrow', id: '0xescrow' },
    ext: {
      group: '0xexternalgroup',
      position: '0xposition',
      tx: '0xtxe',
      index: '0',
      height: '12',
      finality: { rule: 'confirmations', count: '12' },
      owner: '0xowner',
      side: 'long',
      amount: '100',
      lev: '2',
      claim: '0xclaim',
      refund: '0xrefund'
    },
    position: 'posi0:0',
    blck: 124,
    tx: 'txe',
    vo: 0,
    val: '0',
    ins: 'evidencei0',
    num: 6,
    ts: 1700000004
  };
}

function saleResolveRecord() {
  return {
    id: 'sres-resolvei0:0',
    auth: 'sale-authi0:0',
    out: 'failed',
    reason: 'inventory-underfunded',
    blck: 124,
    tx: 'txsres',
    vo: 0,
    val: '0',
    ins: 'resolvei0',
    num: 7,
    ts: 1700000005
  };
}

function perpRows() {
  const policyRecord = { ...perpPolicy(), blck: 123, tx: 'txp', vo: 0, val: '0', ins: 'policyi0', num: 1, ts: 1700000000 };
  const groupRecord = { ...perpGroup(), blck: 123, tx: 'txg', vo: 0, val: '0', ins: 'groupi0', num: 2, ts: 1700000000 };
  const positionRecord = { ...perpPosition(), blck: 124, tx: 'txj', vo: 0, val: '0', ins: 'posi0', num: 3, ts: 1700000001 };
  const evidenceRecord = perpEvidence();
  return [
    { key: 'perp/p/perp-main', value: JSON.stringify(perpPolicy()) },
    { key: 'perp/pl', value: '1' },
    { key: 'perp/pli/0', value: JSON.stringify(policyRecord) },
    { key: 'tx/perp/policy/txp', value: '1' },
    { key: 'txi/perp/policy/txp/0', value: 'perp/pli/0' },
    { key: 'blck/perp/policy/123', value: '1' },
    { key: 'blcki/perp/policy/123/0', value: 'perp/pli/0' },
    { key: 'perp/g/groupi0:0', value: JSON.stringify(perpGroup()) },
    { key: 'perp/g/active-groupi0:0', value: JSON.stringify(staleIndexedPerpGroup()) },
    { key: 'perp/gl', value: '1' },
    { key: 'perp/gli/0', value: JSON.stringify(groupRecord) },
    { key: 'perp/gs/formation', value: '2' },
    { key: 'perp/gsi/formation/0', value: 'groupi0:0' },
    { key: 'perp/gsi/formation/1', value: 'active-groupi0:0' },
    { key: 'perp/gs/active', value: '1' },
    { key: 'perp/gsi/active/0', value: 'active-groupi0:0' },
    { key: 'perp/gpol/perp-main', value: '1' },
    { key: 'perp/gpoli/perp-main/0', value: 'groupi0:0' },
    { key: 'perp/gpair/tap:746170|tap:746170', value: '1' },
    { key: 'perp/gpairi/tap:746170|tap:746170/0', value: 'groupi0:0' },
    { key: 'tx/perp/group/txg', value: '1' },
    { key: 'txi/perp/group/txg/0', value: 'perp/gli/0' },
    { key: 'blck/perp/group/123', value: '1' },
    { key: 'blcki/perp/group/123/0', value: 'perp/gli/0' },
    { key: 'perp/pos/posi0:0', value: JSON.stringify(perpPosition()) },
    { key: 'perp/posl', value: '1' },
    { key: 'perp/posli/0', value: JSON.stringify(positionRecord) },
    { key: 'perp/pgl/groupi0:0', value: '1' },
    { key: 'perp/pgli/groupi0:0/0', value: 'posi0:0' },
    { key: 'perp/pa/address1', value: '1' },
    { key: 'perp/pai/address1/0', value: 'posi0:0' },
    { key: 'tx/perp/join/txj', value: '1' },
    { key: 'txi/perp/join/txj/0', value: 'perp/posli/0' },
    { key: 'blck/perp/join/124', value: '1' },
    { key: 'blcki/perp/join/124/0', value: 'perp/posli/0' },
    { key: 'perp/e/evidence1', value: JSON.stringify(evidenceRecord) },
    { key: 'perp/el', value: '1' },
    { key: 'perp/eli/0', value: JSON.stringify(evidenceRecord) },
    { key: 'perp/eg/groupi0:0', value: '1' },
    { key: 'perp/egi/groupi0:0/0', value: 'evidence1' },
    { key: 'perp/ep/posi0:0', value: '1' },
    { key: 'perp/epi/posi0:0/0', value: 'evidence1' },
    { key: 'perp/ec/eip155:31337', value: '1' },
    { key: 'perp/eci/eip155:31337/0', value: 'evidence1' },
    { key: 'tx/perp/evidence/txe', value: '1' },
    { key: 'txi/perp/evidence/txe/0', value: 'evidence1' },
    { key: 'blck/perp/evidence/124', value: '1' },
    { key: 'blcki/perp/evidence/124/0', value: 'evidence1' },
    { key: 'perp/cl/posi0:0', value: JSON.stringify(perpClaim()) }
  ];
}

function saleRows() {
  const record = saleResolveRecord();
  return [
    { key: 'sresl', value: '1' },
    { key: 'sresli/0', value: JSON.stringify(record) },
    { key: 'sresa/sale-authi0:0', value: '1' },
    { key: 'sresai/sale-authi0:0/0', value: JSON.stringify(record) },
    { key: 'tx/sres/txsres', value: '1' },
    { key: 'txi/sres/txsres/0', value: JSON.stringify(record) },
    { key: 'blck/sres/124', value: '1' },
    { key: 'blcki/sres/124/0', value: JSON.stringify(record) }
  ];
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
