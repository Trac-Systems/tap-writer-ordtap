import { OrdTapExportClient } from './export-client.mjs';
import { TapWriterOrdTapMirror, defaultStartBlockForNetwork } from './mirror.mjs';
import { assertLoopbackTcpEndpoint } from './transport.mjs';

function envInt(name, fallback) {
  const raw = process.env[name];
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function envNonNegativeInt(name, fallback) {
  const raw = process.env[name];
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

const exportUrl = process.env.ORD_TAP_EXPORT_URL || 'http://127.0.0.1:5555';
if (process.env.ORD_TAP_EXPORT_PUBLIC_BIND !== '1') {
  assertLoopbackTcpEndpoint(exportUrl);
}

const client = new OrdTapExportClient({
  baseUrl: exportUrl,
  token: process.env.ORD_TAP_EXPORT_TOKEN,
  consumerId: process.env.ORD_TAP_EXPORT_CONSUMER_ID,
  timeoutMs: envInt('ORD_TAP_EXPORT_TIMEOUT_MS', 60_000)
});

const expectedNetwork = process.env.TAP_WRITER_ORDTAP_NETWORK || null;

const mirror = new TapWriterOrdTapMirror({
  client,
  storage: process.env.TAP_WRITER_ORDTAP_STORAGE || './tap-ordtap',
  coreName: process.env.TAP_WRITER_ORDTAP_CORE_NAME || 'trac-tap',
  snapshotLimit: envInt('TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT', 25_000),
  snapshotLimitBytes: envInt('TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT_BYTES', 32 * 1024 * 1024),
  deltaLimit: envInt('TAP_WRITER_ORDTAP_DELTA_LIMIT', 50_000),
  deltaLimitBytes: envInt('TAP_WRITER_ORDTAP_DELTA_LIMIT_BYTES', 32 * 1024 * 1024),
  emptyCatchupLimit: envInt('TAP_WRITER_ORDTAP_EMPTY_CATCHUP_LIMIT', 1_000),
  startBlock: envNonNegativeInt(
    'TAP_WRITER_ORDTAP_START_BLOCK',
    defaultStartBlockForNetwork(expectedNetwork)
  ),
  pollMs: envInt('TAP_WRITER_ORDTAP_POLL_MS', 5_000),
  retryMs: envNonNegativeInt('TAP_WRITER_ORDTAP_RETRY_MS', envInt('TAP_WRITER_ORDTAP_POLL_MS', 5_000)),
  progressLogMs: envNonNegativeInt('TAP_WRITER_ORDTAP_PROGRESS_LOG_MS', 60_000),
  swarm: process.env.TAP_WRITER_ORDTAP_DISABLE_SWARM !== '1',
  verifyTipState: process.env.TAP_WRITER_ORDTAP_VERIFY_TIP_STATE === '1',
  verifyRollingState: process.env.TAP_WRITER_ORDTAP_VERIFY_ROLLING_STATE === '1',
  expectedNetwork
});

process.on('SIGINT', async () => {
  await mirror.close();
  process.exit(0);
});

process.on('SIGTERM', async () => {
  await mirror.close();
  process.exit(0);
});

await mirror.open();

const existingBlock = await mirror.currentBlock();
if (existingBlock !== null && process.env.TAP_WRITER_ORDTAP_FORCE_SNAPSHOT === '1') {
  throw new Error('refusing to force a snapshot over existing mirror state; use a new storage path');
}
if (existingBlock === null) {
  await mirror.bootstrapSnapshot();
} else {
  console.log(`existing mirror state found at block ${existingBlock}; resuming deltas`);
}

if (process.env.TAP_WRITER_ORDTAP_ONCE === '1') {
  await mirror.close();
} else {
  await mirror.followForever();
}
