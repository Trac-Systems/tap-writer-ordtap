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
    assert.deepEqual(await injectJson(rest, '/getPerpPolicy/perp-main'), {
      result: perpPolicy()
    });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyList?offset=0&max=10'), { result: [perpPolicyRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyEventsByBlockLength/123'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyEventsByBlock/123?offset=0&max=10'), { result: [perpPolicyRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyEventsByTransactionLength/txp'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPolicyEventsByTransaction/txp?offset=0&max=10'), { result: [perpPolicyRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpGroup/groupi0:0'), {
      result: perpGroup()
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupList?offset=0&max=10'), { result: [perpGroupRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPosition/posi0:0'), {
      result: perpPosition()
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStateLength/formation'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByState/formation?offset=0&max=10'), {
      result: [perpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStateLength/active'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByState/active?offset=0&max=10'), {
      result: [staleIndexedPerpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStatusLength/formation'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStatus/formation?offset=0&max=10'), {
      result: [perpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStatusLength/active'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByStatus/active?offset=0&max=10'), {
      result: [staleIndexedPerpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPolicyLength/perp-main'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPolicy/perp-main?offset=0&max=10'), { result: [perpGroup()] });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPairLength/tap%3A746170%7Ctap%3A746170'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPair/tap%3A746170%7Ctap%3A746170?offset=0&max=10'), {
      result: [perpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPairAssetsLength?base_ns=tap&base_tick=tap&quote_ns=tap&quote_tick=tap'), {
      result: 1
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByPairAssets?base_ns=tap&base_tick=tap&quote_ns=tap&quote_tick=tap&offset=0&max=10'), {
      result: [perpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByAddressLength/address1'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupsByAddress/address1?offset=0&max=10'), {
      result: [perpGroup()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupEventsByBlockLength/123'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupEventsByBlock/123?offset=0&max=10'), { result: [perpGroupRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupEventsByTransactionLength/txg'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpGroupEventsByTransaction/txg?offset=0&max=10'), { result: [perpGroupRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionsByAddress/address1?offset=0&max=10'), {
      result: [perpPosition()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionList?offset=0&max=10'), { result: [perpPositionRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionsByGroupLength/groupi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionsByGroup/groupi0:0?offset=0&max=10'), { result: [perpPosition()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPositionsByAddressLength/address1'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpJoinEventsByBlockLength/124'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpJoinEventsByBlock/124?offset=0&max=10'), { result: [perpPositionRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpJoinEventsByTransactionLength/txj'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpJoinEventsByTransaction/txj?offset=0&max=10'), { result: [perpPositionRecord()] });
    assert.deepEqual(await injectJson(rest, '/getPerpCancelEventsByBlockLength/125'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpCancelEventsByBlock/125?offset=0&max=10'), { result: [perpGroup()] });
    assert.deepEqual(await injectJson(rest, '/getPerpActivateEventsByBlockLength/126'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpActivateEventsByBlock/126?offset=0&max=10'), { result: [perpGroup()] });
    assert.deepEqual(await injectJson(rest, '/getPerpCloseEventsByBlockLength/127'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpCloseEventsByBlock/127?offset=0&max=10'), { result: [perpPosition()] });
    assert.deepEqual(await injectJson(rest, '/getPerpLiquidateEventsByBlockLength/128'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpLiquidateEventsByBlock/128?offset=0&max=10'), { result: [perpPosition()] });
    assert.deepEqual(await injectJson(rest, '/getPerpSettleEventsByBlockLength/129'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpSettleEventsByBlock/129?offset=0&max=10'), { result: [perpGroup()] });
    assert.deepEqual(await injectJson(rest, '/getPerpPriceCertificate/cert1'), { result: perpCertificate() });
    assert.deepEqual(await injectJson(rest, '/getPerpPriceCertificateListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpPriceCertificateList?offset=0&max=10'), { result: [perpCertificate()] });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidence/evidence1'), { result: perpEvidence() });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceList?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByGroupLength/groupi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByGroup/groupi0:0?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByPositionLength/posi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByPosition/posi0:0?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByChainLength/eip155%3A31337'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpExternalEvidenceByChain/eip155%3A31337?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpEvidenceEventsByBlockLength/124'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpEvidenceEventsByBlock/124?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpEvidenceEventsByTransactionLength/txe'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpEvidenceEventsByTransaction/txe?offset=0&max=10'), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpLiquidationListLength'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpLiquidationList?offset=0&max=10'), {
      result: [perpPosition()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpSettlement/groupi0:0'), { result: perpSettlement() });
    assert.deepEqual(await injectJson(rest, '/getPerpClaim/posi0:0'), { result: perpClaim() });
    assert.deepEqual(await injectJson(rest, '/getPerpRefund/refundposi0:0'), { result: perpRefund() });
    assert.deepEqual(await injectJson(rest, '/getPerpClaimsByGroupLength/groupi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpClaimsByGroup/groupi0:0?offset=0&max=10'), { result: [perpClaim()] });
    assert.deepEqual(await injectJson(rest, '/getPerpClaimsByAddressLength/address1'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpClaimsByAddress/address1?offset=0&max=10'), {
      result: [perpClaim()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpRefundsByGroupLength/groupi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpRefundsByGroup/groupi0:0?offset=0&max=10'), { result: [perpRefund()] });
    assert.deepEqual(await injectJson(rest, '/getPerpRefundsByAddressLength/address1'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpRefundsByAddress/address1?offset=0&max=10'), { result: [perpRefund()] });
    assert.deepEqual(await injectJson(rest, '/getPerpBountiesByGroupLength/groupi0:0'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpBountiesByGroup/groupi0:0?offset=0&max=10'), {
      result: [perpBounty()]
    });
    assert.deepEqual(await injectJson(rest, '/getPerpBountiesByAddressLength/address1'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpBountiesByAddress/address1?offset=0&max=10'), { result: [perpBounty()] });
    assert.deepEqual(await injectJson(rest, '/getPerpEventByBlockLength/123'), { result: 1 });
    assert.deepEqual(await injectJson(rest, '/getPerpEventByBlock/123?offset=0&max=10'), {
      result: [perpEvent()]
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
    assert.deepEqual(await socketGet(socket, 'perpPolicy', ['perp-main']), {
      result: perpPolicy()
    });
    assert.deepEqual(await socketGet(socket, 'perpPolicyListLength', []), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'perpPolicyList', [0, 10]), {
      result: [perpPolicyRecord()]
    });
    assert.deepEqual(await socketGet(socket, 'perpGroupListLength', []), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'perpGroupList', [0, 10]), {
      result: [perpGroupRecord()]
    });
    assert.deepEqual(await socketGet(socket, 'perpGroupsByStatusLength', ['active']), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'perpPositionListLength', []), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'perpPositionList', [0, 10]), {
      result: [perpPositionRecord()]
    });
    assert.deepEqual(await socketGet(socket, 'perpPositionsByGroup', ['groupi0:0', 0, 10]), {
      result: [perpPosition()]
    });
    assert.deepEqual(await socketGet(socket, 'perpCancelEventsByBlock', [125, 0, 10]), {
      result: [perpGroup()]
    });
    assert.deepEqual(await socketGet(socket, 'perpActivateEventsByBlock', [126, 0, 10]), {
      result: [perpGroup()]
    });
    assert.deepEqual(await socketGet(socket, 'perpCloseEventsByBlock', [127, 0, 10]), {
      result: [perpPosition()]
    });
    assert.deepEqual(await socketGet(socket, 'perpLiquidateEventsByBlock', [128, 0, 10]), {
      result: [perpPosition()]
    });
    assert.deepEqual(await socketGet(socket, 'perpSettleEventsByBlock', [129, 0, 10]), {
      result: [perpGroup()]
    });
    assert.deepEqual(await socketGet(socket, 'perpGroupsByPair', ['tap:746170|tap:746170', 0, 10]), {
      result: [perpGroup()]
    });
    assert.deepEqual(await socketGet(socket, 'perpGroupsByPairAssetsLength', [{ ns: 'tap', tick: 'tap' }, { ns: 'tap', tick: 'tap' }]), {
      result: 1
    });
    assert.deepEqual(await socketGet(socket, 'perpGroupsByPairAssets', [{ ns: 'tap', tick: 'tap' }, { ns: 'tap', tick: 'tap' }, 0, 10]), {
      result: [perpGroup()]
    });
    assert.deepEqual(await socketGet(socket, 'perpPriceCertificate', ['cert1']), {
      result: perpCertificate()
    });
    assert.deepEqual(await socketGet(socket, 'perpPriceCertificateListLength', []), { result: 1 });
    assert.deepEqual(await socketGet(socket, 'perpPriceCertificateList', [0, 10]), {
      result: [perpCertificate()]
    });
    assert.deepEqual(await socketGet(socket, 'perpExternalEvidence', ['evidence1']), {
      result: perpEvidence()
    });
    assert.deepEqual(await socketGet(socket, 'perpExternalEvidenceByGroup', ['groupi0:0', 0, 10]), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await socketGet(socket, 'perpExternalEvidenceByChain', ['eip155:31337', 0, 10]), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await socketGet(socket, 'perpEvidenceEventsByTransaction', ['txe', 0, 10]), {
      result: [perpEvidence()]
    });
    assert.deepEqual(await socketGet(socket, 'perpClaimsByGroup', ['groupi0:0', 0, 10]), {
      result: [perpClaim()]
    });
    assert.deepEqual(await socketGet(socket, 'perpRefund', ['refundposi0:0']), {
      result: perpRefund()
    });
    assert.deepEqual(await socketGet(socket, 'perpRefundsByAddress', ['address1', 0, 10]), {
      result: [perpRefund()]
    });
    assert.deepEqual(await socketGet(socket, 'perpBountiesByAddress', ['address1', 0, 10]), {
      result: [perpBounty()]
    });
    assert.deepEqual(await socketGet(socket, 'perpEventByBlock', [123, 0, 10]), {
      result: [perpEvent()]
    });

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
    { key: 'lc/cert-locki0:0', value: JSON.stringify(certifiedLockConsumeRecord()) },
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

function perpPolicyRecord() {
  return { ...perpPolicy(), blck: 123, tx: 'txp', vo: 0, val: '0', ins: 'policyi0', num: 1, ts: 1700000000 };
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

function perpGroupRecord() {
  return { ...perpGroup(), blck: 123, tx: 'txg', vo: 0, val: '0', ins: 'groupi0', num: 2, ts: 1700000000 };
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

function perpPositionRecord() {
  return { ...perpPosition(), blck: 124, tx: 'txj', vo: 0, val: '0', ins: 'posi0', num: 3, ts: 1700000001 };
}

function staleIndexedPerpGroup() {
  return {
    ...perpGroup(),
    id: 'active-groupi0:0',
    state: 'active'
  };
}

function perpCertificate() {
  return {
    id: 'cert1',
    v: '1',
    dom: 'tap-perp-price-v1',
    policy: 'perp-main',
    pid: 'perp-main',
    ph: 'a'.repeat(64),
    group: 'groupi0:0',
    gid: 'groupi0:0',
    gh: 'c'.repeat(64),
    purpose: 'settlement',
    payload_hash: 'b'.repeat(64),
    state_hash: 'd'.repeat(64),
    seq: '1',
    valid_from: 120,
    valid_until: 150,
    price: { p: '100', q: '1', seq: '1' },
    blck: 123,
    tx: 'txs',
    vo: 0,
    val: '0',
    ins: 'settlei0',
    num: 4,
    ts: 1700000002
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

function perpSettlement() {
  return {
    group: 'groupi0:0',
    state: 'settled',
    final_price: { p: '100', q: '1', seq: '1' },
    settlement: {
      total_equity: '100',
      claim_pool: '98',
      assigned: '98',
      fee: '2',
      fees: [{ tt: 'a', to: 'fee', share: '10000', rl: 'pf', amt: '2' }],
      defaulted: false
    },
    collateral: { ty: 'tap', tick: 'tap', tick_key: '"tap"' },
    blck: 123,
    tx: 'txs',
    vo: 0,
    val: '0',
    ins: 'settlei0',
    num: 4,
    ts: 1700000002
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

function perpRefund() {
  return {
    position: 'refundposi0:0',
    group: 'groupi0:0',
    owner: 'address1',
    target: 'address1',
    amount: '100',
    tick: 'tap',
    tick_key: '"tap"',
    blck: 125,
    tx: 'txr',
    vo: 0,
    val: '0',
    ins: 'refundi0',
    num: 7,
    ts: 1700000005
  };
}

function perpBounty() {
  return {
    group: 'groupi0:0',
    receiver: 'address1',
    amount: '1',
    kind: 'settle',
    ref: 'groupi0:0',
    tick: 'tap',
    tick_key: '"tap"',
    blck: 123,
    tx: 'txs',
    vo: 0,
    val: '0',
    ins: 'settlei0',
    num: 4,
    ts: 1700000002
  };
}

function perpEvent() {
  return {
    kind: 'settlement',
    id: 'groupi0:0',
    data: perpSettlement(),
    blck: 123,
    tx: 'txs',
    vo: 0,
    val: '0',
    ins: 'settlei0',
    num: 4,
    ts: 1700000002
  };
}

function perpRows() {
  const policyRecord = perpPolicyRecord();
  const groupRecord = perpGroupRecord();
  const positionRecord = perpPositionRecord();
  const evidenceRecord = perpEvidence();
  const refundRecord = perpRefund();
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
    { key: 'perp/ga/address1', value: '1' },
    { key: 'perp/gai/address1/0', value: 'groupi0:0' },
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
    { key: 'blck/perp/cancel/125', value: '1' },
    { key: 'blcki/perp/cancel/125/0', value: 'groupi0:0' },
    { key: 'blck/perp/activate/126', value: '1' },
    { key: 'blcki/perp/activate/126/0', value: 'groupi0:0' },
    { key: 'blck/perp/close/127', value: '1' },
    { key: 'blcki/perp/close/127/0', value: 'posi0:0' },
    { key: 'blck/perp/liquidate/128', value: '1' },
    { key: 'blcki/perp/liquidate/128/0', value: 'posi0:0' },
    { key: 'blck/perp/settle/129', value: '1' },
    { key: 'blcki/perp/settle/129/0', value: 'groupi0:0' },
    { key: 'perp/c/cert1', value: JSON.stringify(perpCertificate()) },
    { key: 'perp/certl', value: '1' },
    { key: 'perp/certi/0', value: JSON.stringify(perpCertificate()) },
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
    { key: 'perp/ll', value: '1' },
    { key: 'perp/lli/0', value: JSON.stringify(perpPosition()) },
    { key: 'perp/st/groupi0:0', value: JSON.stringify(perpSettlement()) },
    { key: 'perp/cl/posi0:0', value: JSON.stringify(perpClaim()) },
    { key: 'perp/rf/refundposi0:0', value: JSON.stringify(refundRecord) },
    { key: 'perp/claimg/groupi0:0', value: '1' },
    { key: 'perp/claimgi/groupi0:0/0', value: JSON.stringify(perpClaim()) },
    { key: 'perp/claima/address1', value: '1' },
    { key: 'perp/claimai/address1/0', value: JSON.stringify(perpClaim()) },
    { key: 'perp/refundg/groupi0:0', value: '1' },
    { key: 'perp/refundgi/groupi0:0/0', value: JSON.stringify(refundRecord) },
    { key: 'perp/refunda/address1', value: '1' },
    { key: 'perp/refundai/address1/0', value: JSON.stringify(refundRecord) },
    { key: 'perp/bg/groupi0:0', value: '1' },
    { key: 'perp/bgi/groupi0:0/0', value: JSON.stringify(perpBounty()) },
    { key: 'perp/ba/address1', value: '1' },
    { key: 'perp/bai/address1/0', value: JSON.stringify(perpBounty()) },
    { key: 'blck/perp/event/123', value: '1' },
    { key: 'blcki/perp/event/123/0', value: JSON.stringify(perpEvent()) }
  ];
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
