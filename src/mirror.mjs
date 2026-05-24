import Corestore from 'corestore';
import Hyperbee from 'hyperbee';
import Hyperswarm from 'hyperswarm';
import HyperDHT from 'hyperdht';
import goodbye from 'graceful-goodbye';
import b4a from 'b4a';
import { createHash } from 'node:crypto';

const DEFAULT_BOOTSTRAP = [
  '116.202.214.143:10001',
  '116.202.214.149:10001',
  'node1.hyperdht.org:49737',
  'node2.hyperdht.org:49737',
  'node3.hyperdht.org:49737'
];

export const MAINNET_TAP_START_BLOCK = 779832;

export function defaultStartBlockForNetwork(network) {
  return String(network ?? '').toLowerCase() === 'mainnet' ? MAINNET_TAP_START_BLOCK : 0;
}

export class TapWriterOrdTapMirror {
  constructor({
    client,
    storage = './tap-ordtap',
    coreName = 'trac-tap',
    snapshotLimit = 25000,
    snapshotLimitBytes = 32 * 1024 * 1024,
    deltaLimit = 50000,
    deltaLimitBytes = 32 * 1024 * 1024,
    pollMs = 5000,
    progressLogMs = 60000,
    swarm = true,
    verifyTipState = false,
    verifyRollingState = false,
    emptyCatchupLimit = 1000,
    startBlock = 0,
    retryMs = null,
    expectedNetwork = null,
    bootstrap = DEFAULT_BOOTSTRAP,
    logger = console
  }) {
    if (!client) throw new Error('client is required');
    this.client = client;
    this.storage = storage;
    this.coreName = coreName;
    this.snapshotLimit = snapshotLimit;
    this.snapshotLimitBytes = snapshotLimitBytes;
    this.deltaLimit = deltaLimit;
    this.deltaLimitBytes = deltaLimitBytes;
    this.pollMs = pollMs;
    this.progressLogMs = progressLogMs;
    this.swarmEnabled = swarm;
    this.verifyTipState = verifyTipState;
    this.verifyRollingState = verifyRollingState;
    this.emptyCatchupLimit = emptyCatchupLimit;
    this.startBlock = toNonNegativeInteger(startBlock, 'startBlock');
    this.retryMs = retryMs === null || retryMs === undefined
      ? this.pollMs
      : toNonNegativeInteger(retryMs, 'retryMs');
    this.expectedNetwork = expectedNetwork;
    this.bootstrap = bootstrap;
    this.logger = logger;
    this.stopped = false;
    this.lastDeltaBlock = 0;
    this.lastDeltaSequence = 0;
    this.lastProgressLogAt = 0;
  }

  async open() {
    this.store = new Corestore(this.storage);
    this.core = this.store.get({ name: this.coreName });
    await this.core.ready();
    this.bee = new Hyperbee(this.core, {
      keyEncoding: 'utf-8',
      valueEncoding: 'utf-8'
    });
    await this.bee.ready();
    await this.verifySourceIdentity();
    const savedDelta = await this.readDeltaCursor();
    if (savedDelta) {
      this.lastDeltaBlock = savedDelta.block;
      this.lastDeltaSequence = savedDelta.sequence;
    } else {
      const block = await this.currentBlock();
      if (block !== null) {
        this.lastDeltaBlock = block + 1;
        this.lastDeltaSequence = 0;
      }
    }

    if (this.swarmEnabled) {
      const dht = new HyperDHT({ bootstrap: this.bootstrap });
      this.swarm = new Hyperswarm({ maxPeers: 256, maxParallel: 128, dht });
      this.swarm.on('connection', conn => this.core.replicate(conn));
      const discovery = this.swarm.join(this.core.discoveryKey, { server: true, client: true });
      await discovery.flushed();
      const findingPeers = this.store.findingPeers();
      await this.swarm.flush();
      await findingPeers();
      goodbye(() => this.swarm.destroy());
    }

    this.logger.log(`tap-writer-ordtap key: ${b4a.toString(this.core.key, 'hex')}`);
  }

  async verifySourceIdentity() {
    if (typeof this.client.hello !== 'function') return;
    const hello = await this.client.hello();
    const network = hello.network ? String(hello.network) : '';
    const protocol = hello.export_protocol ? String(hello.export_protocol) : '';
    if (this.expectedNetwork && network && network !== this.expectedNetwork) {
      throw new Error(`ord-tap export network mismatch: expected ${this.expectedNetwork}, got ${network}`);
    }

    const savedNetwork = await this.bee.get('mirror/source-network');
    if (savedNetwork && network && savedNetwork.value !== network) {
      throw new Error(`ord-tap export network changed from ${savedNetwork.value} to ${network}`);
    }
    const savedProtocol = await this.bee.get('mirror/export-protocol');
    if (savedProtocol && protocol && savedProtocol.value !== protocol) {
      throw new Error(`ord-tap export protocol changed from ${savedProtocol.value} to ${protocol}`);
    }
    if (network) await this.bee.put('mirror/source-network', network);
    if (protocol) await this.bee.put('mirror/export-protocol', protocol);
  }

  async close() {
    this.stopped = true;
    if (this.swarm) await this.swarm.destroy();
    if (this.store) await this.store.close();
  }

  async currentBlock() {
    if (!this.bee) return null;
    const block = await this.bee.get('block');
    if (!block) return null;
    const parsed = Number(block.value);
    return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : null;
  }

  async bootstrapSnapshot() {
    await this.ensureSnapshotTargetClean();
    let afterKey = '';
    let copied = 0;
    const source = await this.openSourceSnapshot();
    const sourceHeight = Number(source.source_height ?? 0);
    const sourceDigest = String(source.state_digest ?? source.source_digest ?? '');
    const sourceRowCount = Number(source.row_count ?? source.source_row_count ?? -1);
    const snapshotId = source.snapshot_id ? String(source.snapshot_id) : null;
    if (
      !Number.isSafeInteger(sourceHeight) ||
      sourceHeight < 0 ||
      !sourceDigest ||
      !Number.isSafeInteger(sourceRowCount) ||
      sourceRowCount < 0
    ) {
      throw new Error('invalid source state digest');
    }

    if (this.startBlock > 0 && sourceHeight <= this.startBlock) {
      if (snapshotId && typeof this.client.snapshotClose === 'function') {
        await this.client.snapshotClose({ snapshotId }).catch(() => {});
      }
      await this.initializeWaitingForStart(sourceHeight, sourceDigest, sourceRowCount);
      return;
    }

    const snapshotHasher = createHash('sha256');
    let rollingState = emptyRollingState();
    let snapshotRows = 0;

    try {
      for (;;) {
        const page = snapshotId && typeof this.client.snapshotRead === 'function'
          ? await this.client.snapshotRead({
              snapshotId,
              afterKey,
              limitRows: this.snapshotLimit,
              limitBytes: this.snapshotLimitBytes
            })
          : await this.client.snapshot({
              afterKey,
              limit: this.snapshotLimit,
              limitBytes: this.snapshotLimitBytes
            });

        if (!Array.isArray(page.rows)) {
          throw new Error('invalid snapshot response: rows missing');
        }
        if (sourceHeight !== Number(page.source_height ?? 0)) {
          throw new Error('ord-tap snapshot source height changed during export; retry snapshot');
        }

        if (page.rows.length === 0) {
          break;
        }

        const batch = this.bee.batch();
        for (const row of page.rows) {
          validateSnapshotRow(row);
          digestPair(snapshotHasher, row.key, row.value);
          rollingState = rollingApply(rollingState, row.key, null, row.value);
          snapshotRows += 1;
          await batch.put(row.key, row.value);
        }
        await batch.flush();

        copied += page.rows.length;
        afterKey = page.next_key || page.rows[page.rows.length - 1].key;
        this.logger.log(`snapshot rows copied: ${copied}`);

        if (page.rows.length < this.snapshotLimit || !page.next_key) {
          break;
        }
      }
    } finally {
      if (snapshotId && typeof this.client.snapshotClose === 'function') {
        await this.client.snapshotClose({ snapshotId }).catch(() => {});
      }
    }

    const localDigest = snapshotHasher.digest('hex');
    if (localDigest !== sourceDigest || snapshotRows !== sourceRowCount) {
      throw new Error('snapshot state digest mismatch');
    }
    const confirm = await this.readSourceStateDigest();
    if (
      Number(confirm.source_height ?? 0) !== sourceHeight ||
      String(confirm.state_digest ?? '') !== sourceDigest ||
      Number(confirm.row_count ?? -1) !== sourceRowCount
    ) {
      throw new Error('ord-tap snapshot digest changed during export; retry snapshot');
    }

    const hasPublicBlock = sourceHeight > 0;
    const watermark = hasPublicBlock ? sourceHeight - 1 : null;
    if (hasPublicBlock) {
      await this.bee.put('block', String(watermark));
    } else {
      await this.bee.del('block');
    }
    await this.bee.put('mirror/source-digest', sourceDigest);
    await this.bee.put('mirror/source-row-count', String(sourceRowCount));
    await this.bee.put('mirror/rolling-state-digest', rollingState.digest);
    await this.bee.put('mirror/rolling-state-row-count', String(rollingState.rowCount));
    if (hasPublicBlock) {
      await this.bee.put('mirror/rolling-state-block', String(watermark));
      await this.bee.put('mirror/last-public-block', String(watermark));
    } else {
      await this.bee.del('mirror/rolling-state-block');
      await this.bee.del('mirror/last-public-block');
    }
    await this.bee.put('mirror/last-delta-block', String(sourceHeight));
    await this.bee.put('mirror/last-delta-sequence', '0');
    this.lastDeltaBlock = sourceHeight;
    this.lastDeltaSequence = 0;
    this.logger.log(
      hasPublicBlock
        ? `snapshot complete at ord-tap watermark ${watermark}`
        : 'snapshot complete before first ord-tap block'
    );
  }

  async initializeWaitingForStart(sourceHeight, sourceDigest, sourceRowCount) {
    const batch = this.bee.batch();
    await batch.del('block');
    await batch.put('mirror/source-digest', sourceDigest);
    await batch.put('mirror/source-row-count', String(sourceRowCount));
    await batch.put('mirror/rolling-state-digest', emptyRollingState().digest);
    await batch.put('mirror/rolling-state-row-count', '0');
    await batch.del('mirror/rolling-state-block');
    await batch.del('mirror/last-public-block');
    await batch.put('mirror/start-block', String(this.startBlock));
    await batch.put('mirror/last-delta-block', String(this.startBlock));
    await batch.put('mirror/last-delta-sequence', '0');
    await batch.flush();
    this.lastDeltaBlock = this.startBlock;
    this.lastDeltaSequence = 0;
    this.logger.log(
      `snapshot postponed: ord-tap source height ${sourceHeight} is before TAP start block ${this.startBlock}`
    );
  }

  async openSourceSnapshot() {
    if (typeof this.client.snapshotOpen === 'function') {
      return this.client.snapshotOpen();
    }
    return this.readSourceStateDigest();
  }

  async readSourceStateDigest() {
    if (typeof this.client.stateDigest !== 'function') {
      throw new Error('ord-tap state digest export is required');
    }
    return this.client.stateDigest();
  }

  async ensureSnapshotTargetClean() {
    for await (const { key } of this.bee.createReadStream()) {
      if (!isMirrorOnlyKey(key)) {
        throw new Error('snapshot target is not clean; use a new storage path');
      }
    }
  }

  async readDeltaCursor() {
    const block = await this.bee.get('mirror/last-delta-block');
    const sequence = await this.bee.get('mirror/last-delta-sequence');
    if (!block || !sequence) return null;
    const parsedBlock = Number(block.value);
    const parsedSequence = Number(sequence.value);
    if (
      !Number.isSafeInteger(parsedBlock) ||
      parsedBlock < 0 ||
      !Number.isSafeInteger(parsedSequence) ||
      parsedSequence < 0
    ) {
      throw new Error('invalid persisted delta cursor');
    }
    return { block: parsedBlock, sequence: parsedSequence };
  }

  async followOnce() {
    const retention = await this.verifyRetentionCursor();

    const page = await this.client.deltas({
      fromBlock: this.lastDeltaBlock,
      fromSequence: this.lastDeltaSequence,
      limit: this.deltaLimit,
      limitBytes: this.deltaLimitBytes
    });

    if (!Array.isArray(page.rows) || page.rows.length === 0) {
      const advanced = await this.catchUpEmptyBlocks(this.coveredWatermark(retention));
      if (this.verifyTipState && retention && advanced > 0) {
        await this.verifyCurrentStateDigestIfAtTip(retention);
      }
      return advanced;
    }

    const firstRowHeight = Number(page.rows[0]?.height);
    if (Number.isSafeInteger(firstRowHeight) && firstRowHeight > this.lastDeltaBlock) {
      const advanced = await this.catchUpEmptyBlocks(firstRowHeight - 1);
      if (advanced > 0) return advanced;
    }

    const written = await this.applyDeltaPageBlocks(page);

    if (this.verifyTipState && retention && written > 0) {
      await this.verifyCurrentStateDigestIfAtTip(retention);
    }

    return written;
  }

  async applyDeltaPageBlocks(page) {
    if (!Array.isArray(page.rows)) {
      throw new Error('invalid delta response: rows missing');
    }
    if (page.rows.length === 0) return 0;

    let written = 0;
    let offset = 0;
    while (offset < page.rows.length) {
      const rowHeight = Number(page.rows[offset]?.height);
      if (!Number.isSafeInteger(rowHeight)) {
        throw new Error('invalid delta response: row height missing');
      }
      if (rowHeight > this.lastDeltaBlock) {
        return written;
      }
      if (rowHeight < this.lastDeltaBlock) {
        throw new Error(`delta row ${rowHeight} is behind mirror cursor ${this.lastDeltaBlock}`);
      }

      let end = offset;
      while (end < page.rows.length && Number(page.rows[end].height) === rowHeight) {
        validateDeltaRow(page.rows[end]);
        end += 1;
      }
      const rows = page.rows.slice(offset, end);
      const digest = await this.fetchBlockDigest(rowHeight);
      const expectedRows = Number(digest.delta_rows);
      if (!Number.isSafeInteger(expectedRows) || expectedRows < 0) {
        throw new Error(`invalid delta row count for block ${rowHeight}`);
      }
      if (rows.length < expectedRows) {
        if (written > 0) return written;
        const block = await this.readCompleteDeltaBlock(page);
        if (!block) return 0;
        return await this.applyBlockRows(block.rows, block.digest) ? block.rows.length : 0;
      }
      if (rows.length > expectedRows) {
        throw new Error(`delta block ${rowHeight} has too many rows`);
      }

      this.verifyBlockRows(rows, digest);
      if (!(await this.applyBlockRows(rows, digest))) {
        return written;
      }
      written += rows.length;
      offset = end;
    }
    return written;
  }

  async readCompleteDeltaBlock(initialPage) {
    let page = initialPage;
    let rows = [];
    let height = null;
    let digest = null;

    for (;;) {
      if (!Array.isArray(page.rows)) {
        throw new Error('invalid delta response: rows missing');
      }

      for (const row of page.rows) {
        validateDeltaRow(row);
        const rowHeight = Number(row.height);
        if (height === null) height = rowHeight;
        if (rowHeight !== height) break;
        rows.push(row);
      }

      if (rows.length === 0) return null;
      digest ??= await this.fetchBlockDigest(height);
      const expectedRows = Number(digest.delta_rows);
      if (!Number.isSafeInteger(expectedRows) || expectedRows < 0) {
        throw new Error(`invalid delta row count for block ${height}`);
      }
      if (rows.length === expectedRows) {
        this.verifyBlockRows(rows, digest);
        return { rows, digest };
      }
      if (rows.length > expectedRows) {
        throw new Error(`delta block ${height} has too many rows`);
      }
      if (!page.next) {
        throw new Error(
          `incomplete delta block ${height}: got ${rows.length}, expected ${expectedRows}`
        );
      }
      const [nextBlock, nextSequence] = page.next;
      if (Number(nextBlock) !== height) {
        throw new Error(
          `incomplete delta block ${height}: got ${rows.length}, expected ${expectedRows}`
        );
      }
      page = await this.client.deltas({
        fromBlock: Number(nextBlock),
        fromSequence: Number(nextSequence),
        limit: this.deltaLimit,
        limitBytes: this.deltaLimitBytes
      });
    }
  }

  async catchUpEmptyBlocks(targetWatermark) {
    if (targetWatermark === null || targetWatermark === undefined) return 0;
    let target = Number(targetWatermark);
    if (!Number.isSafeInteger(target) || target < this.lastDeltaBlock) return 0;
    target = Math.min(target, this.lastDeltaBlock + this.emptyCatchupLimit - 1);

    let advanced = 0;
    for (let height = this.lastDeltaBlock; height <= target; height += 1) {
      const digest = await this.fetchBlockDigest(height);
      if (Number(digest.delta_rows) !== 0 || String(digest.delta_digest) !== deltaBlockDigest([])) {
        throw new Error(`missing delta rows for block ${height}`);
      }
      if (!(await this.applyEmptyBlock(height, digest))) {
        return advanced;
      }
      advanced += 1;
    }
    return advanced;
  }

  async verifyRetentionCursor() {
    if (typeof this.client.retention !== 'function') return null;
    const status = await this.client.retention();
    const currentBlock = await this.currentBlock();
    const waitingForStart = currentBlock === null &&
      this.startBlock > 0 &&
      this.lastDeltaBlock === this.startBlock &&
      this.lastDeltaSequence === 0;
    const hasMirrorState = currentBlock !== null ||
      this.lastDeltaSequence > 0 ||
      (this.lastDeltaBlock > 0 && !waitingForStart);
    if (hasMirrorState) {
      const exportEnabledFrom = numberOrNull(status.export_enabled_from_height);
      const exportCoverageTip = numberOrNull(status.export_coverage_tip);
      if (exportEnabledFrom === null || exportCoverageTip === null) {
        throw new Error(
          'ord-tap export coverage metadata missing; use a fresh storage path after enabling export'
        );
      }
      if (this.lastDeltaBlock < exportEnabledFrom) {
        throw new Error(
          `ord-tap export delta coverage starts at block ${exportEnabledFrom}; mirror cursor ${this.lastDeltaBlock} is stale; use a fresh storage path`
        );
      }
      const watermark = numberOrNull(status.watermark);
      if (watermark !== null && exportCoverageTip < watermark) {
        throw new Error(
          `ord-tap export coverage is behind indexed tip: coverage ${exportCoverageTip}, watermark ${watermark}`
        );
      }
      if (this.verifyRollingState) {
        const rollingEnabledFrom = numberOrNull(status.rolling_enabled_from_height);
        const rollingStateTip = numberOrNull(status.rolling_state_tip);
        if (
          rollingEnabledFrom === null ||
          rollingStateTip === null ||
          typeof status.rolling_state_digest !== 'string' ||
          numberOrNull(status.rolling_state_row_count) === null
        ) {
          throw new Error(
            'ord-tap export rolling state metadata missing; use a fresh storage path after enabling rolling export'
          );
        }
        if (this.lastDeltaBlock < rollingEnabledFrom) {
          throw new Error(
            `ord-tap rolling export coverage starts at block ${rollingEnabledFrom}; mirror cursor ${this.lastDeltaBlock} is stale; use a fresh storage path`
          );
        }
        if (watermark !== null && rollingStateTip < watermark) {
          throw new Error(
            `ord-tap rolling export coverage is behind indexed tip: rolling ${rollingStateTip}, watermark ${watermark}`
          );
        }
      }
    }
    if (
      status.earliest_retained_block !== null &&
      status.earliest_retained_block !== undefined &&
      this.lastDeltaBlock < Number(status.earliest_retained_block) &&
      typeof this.client.blockDigest !== 'function'
    ) {
      throw new Error(
        `retention safety violation: need block verification from ${this.lastDeltaBlock}, earliest retained delta is ${status.earliest_retained_block}`
      );
    }
    return status;
  }

  coveredWatermark(retention) {
    if (!retention) return null;
    const watermark = numberOrNull(retention.watermark);
    const exportCoverageTip = numberOrNull(retention.export_coverage_tip);
    if (watermark === null || exportCoverageTip === null) return null;
    let covered = Math.min(watermark, exportCoverageTip);
    if (this.verifyRollingState) {
      const rollingStateTip = numberOrNull(retention.rolling_state_tip);
      if (rollingStateTip === null) return null;
      covered = Math.min(covered, rollingStateTip);
    }
    return covered;
  }

  async verifyCurrentStateDigestIfAtTip(retention) {
    const currentBlock = await this.currentBlock();
    if (currentBlock === null || Number(retention.watermark) !== currentBlock) return;
    await this.verifyCurrentStateDigest();
  }

  async verifyCurrentStateDigest() {
    if (typeof this.client.stateDigest !== 'function') {
      throw new Error('ord-tap state digest export is required');
    }
    const source = await this.readSourceStateDigest();
    const local = await this.computeExportStateDigest();
    if (
      Number(source.row_count) !== local.rowCount ||
      String(source.state_digest) !== local.digest
    ) {
      throw new Error('tip state digest mismatch');
    }
  }

  async fetchBlockDigest(height) {
    if (typeof this.client.blockDigest !== 'function') {
      throw new Error('ord-tap block digest export is required');
    }
    const digest = await this.client.blockDigest({ height });
    if (Number(digest.height) !== height) {
      throw new Error(`block digest height mismatch for ${height}`);
    }
    return digest;
  }

  verifyBlockRows(rows, digest) {
    const groups = groupDeltaRows(rows);
    if (groups.length !== 1) {
      throw new Error('delta rows must contain exactly one complete block');
    }
    const height = Number(rows[0].height);
    if (Number(digest.delta_rows) !== rows.length) {
      throw new Error(
        `incomplete delta block ${height}: got ${rows.length}, expected ${digest.delta_rows}`
      );
    }
    if (String(digest.delta_digest) !== deltaBlockDigest(rows)) {
      throw new Error(`delta digest mismatch for block ${height}`);
    }
    if (digest.block_hash) {
      for (const row of rows) {
        if (row.block_hash && row.block_hash !== digest.block_hash) {
          throw new Error(`block hash mismatch for block ${height}`);
        }
      }
    }
    return digest;
  }

  async applyEmptyBlock(rowBlock, digest) {
    const currentBlock = await this.currentBlock();
    if (currentBlock !== null && rowBlock > currentBlock + 1) {
      throw new Error(`missing delta block before ${rowBlock}; current public block is ${currentBlock}`);
    }
    if (await this.handleBlockHash({ height: rowBlock, block_hash: digest.block_hash })) {
      return false;
    }
    if (await this.handleParentBlockHash(digest, rowBlock)) {
      return false;
    }
    const rollingState = await this.verifyRollingBlockState(rowBlock, digest, []);

    const batch = this.bee.batch();
    if (await this.bee.get(`s/${rowBlock}`) === null) {
      await batch.put(`s/${rowBlock}`, String(this.core.length));
    }
    if (digest.block_hash) {
      await batch.put(`mirror/block-hash/${rowBlock}`, digest.block_hash);
    }
    if (digest.parent_block_hash && rowBlock > 0) {
      await batch.put(`mirror/block-hash/${rowBlock - 1}`, digest.parent_block_hash);
    }
    await batch.put('block', String(rowBlock));
    if (rollingState) {
      await batch.put('mirror/rolling-state-digest', rollingState.digest);
      await batch.put('mirror/rolling-state-row-count', String(rollingState.rowCount));
      await batch.put('mirror/rolling-state-block', String(rowBlock));
    }
    await batch.put('mirror/last-public-block', String(rowBlock));
    await batch.put('mirror/last-delta-block', String(rowBlock + 1));
    await batch.put('mirror/last-delta-sequence', '0');
    await batch.flush();
    this.lastDeltaBlock = rowBlock + 1;
    this.lastDeltaSequence = 0;
    return true;
  }

  async applyBlockRows(rows, digest) {
    const rowBlock = Number(rows[0].height);
    const currentBlock = await this.currentBlock();
    if (currentBlock !== null && rowBlock > currentBlock + 1) {
      throw new Error(`missing delta block before ${rowBlock}; current public block is ${currentBlock}`);
    }
    if (await this.handleBlockHash({ height: rowBlock, block_hash: digest.block_hash })) {
      return false;
    }
    if (await this.handleParentBlockHash(digest, rowBlock)) {
      return false;
    }
    const rollingState = await this.verifyRollingBlockState(rowBlock, digest, rows);

    const batch = this.bee.batch();
    if (await this.bee.get(`s/${rowBlock}`) === null) {
      await batch.put(`s/${rowBlock}`, String(this.core.length));
    }
    if (digest.block_hash) {
      await batch.put(`mirror/block-hash/${rowBlock}`, digest.block_hash);
    }
    if (digest.parent_block_hash && rowBlock > 0) {
      await batch.put(`mirror/block-hash/${rowBlock - 1}`, digest.parent_block_hash);
    }

    for (const row of rows) {
      if (row.op === 'put') {
        await batch.put(row.key, row.value ?? '');
      } else if (row.op === 'del') {
        await batch.del(row.key);
      } else {
        throw new Error(`unknown delta op: ${row.op}`);
      }
    }

    await batch.put('block', String(rowBlock));
    if (rollingState) {
      await batch.put('mirror/rolling-state-digest', rollingState.digest);
      await batch.put('mirror/rolling-state-row-count', String(rollingState.rowCount));
      await batch.put('mirror/rolling-state-block', String(rowBlock));
    }
    await batch.put('mirror/last-public-block', String(rowBlock));
    await batch.put('mirror/last-delta-block', String(rowBlock + 1));
    await batch.put('mirror/last-delta-sequence', '0');
    await batch.flush();
    this.lastDeltaBlock = rowBlock + 1;
    this.lastDeltaSequence = 0;
    return true;
  }

  async verifyRollingBlockState(rowBlock, digest, rows) {
    if (!this.verifyRollingState) return null;
    const expectedDigest = digest.rolling_state_digest;
    const expectedRowCount = numberOrNull(digest.rolling_state_row_count);
    if (typeof expectedDigest !== 'string' || expectedRowCount === null) {
      throw new Error(`rolling state digest missing for block ${rowBlock}`);
    }

    let state = await this.readRollingState();
    const overlay = new Map();

    for (const row of rows) {
      const oldValue = overlay.has(row.key)
        ? overlay.get(row.key)
        : (await this.bee.get(row.key))?.value ?? null;
      const newValue = row.op === 'put' ? row.value ?? '' : null;
      state = rollingApply(state, row.key, oldValue, newValue);
      overlay.set(row.key, newValue);
    }

    if (state.digest !== expectedDigest || state.rowCount !== expectedRowCount) {
      throw new Error(`rolling state digest mismatch for block ${rowBlock}`);
    }
    return state;
  }

  async readRollingState() {
    const digest = await this.bee.get('mirror/rolling-state-digest');
    const rowCount = await this.bee.get('mirror/rolling-state-row-count');
    if (!digest || !rowCount) {
      throw new Error('local rolling state missing; use a fresh storage path or run without TAP_WRITER_ORDTAP_VERIFY_ROLLING_STATE');
    }
    const parsedRowCount = numberOrNull(rowCount.value);
    if (typeof digest.value !== 'string' || !/^[0-9a-f]{64}$/.test(digest.value) || parsedRowCount === null) {
      throw new Error('invalid local rolling state');
    }
    return {
      digest: digest.value,
      rowCount: parsedRowCount
    };
  }

  async handleBlockHash(row) {
    if (!row.block_hash) return false;
    const rowBlock = Number(row.height);
    const existing = await this.bee.get(`mirror/block-hash/${rowBlock}`);
    if (!existing || existing.value === row.block_hash) return false;

    await this.truncateForReorg(rowBlock);
    return true;
  }

  async handleParentBlockHash(digest, rowBlock) {
    if (!digest.parent_block_hash || rowBlock <= 0) return false;
    const parentHeight = rowBlock - 1;
    const existing = await this.bee.get(`mirror/block-hash/${parentHeight}`);
    if (!existing || existing.value === digest.parent_block_hash) return false;

    await this.truncateForReorg(parentHeight);
    return true;
  }

  async truncateForReorg(reorgHeight) {
    let reindex = Number(reorgHeight);
    let savepoint = await this.bee.get(`s/${reindex}`);
    if (savepoint === null) {
      reindex = 0;
    }
    for (let distance = 1; distance <= 1000; distance += 1) {
      if (savepoint !== null) break;
      reindex = Math.max(0, Number(reorgHeight) - 7 - distance);
      savepoint = await this.bee.get(`s/${reindex}`);
      if (savepoint !== null) break;
    }
    if (savepoint === null) {
      throw new Error(`reorg at ${reorgHeight} has no usable savepoint`);
    }

    await this.core.truncate(Number(savepoint.value));
    const existing = await this.bee.get('reorgs');
    const reorgs = existing ? JSON.parse(existing.value) : [];
    reorgs.push(Number(reorgHeight));
    await this.bee.put('reorgs', JSON.stringify(reorgs));
    await this.bee.put(`mirror/reorg-processed/${reorgHeight}`, '');
    this.lastDeltaBlock = reindex;
    this.lastDeltaSequence = 0;
    this.logger.log(`reorg detected at ${reorgHeight}; truncated to savepoint ${reindex}`);
  }

  async followForever() {
    while (!this.stopped) {
      try {
        const written = await this.followOnce();
        await this.maybeLogProgress();
        if (written === 0) {
          await sleep(this.pollMs);
        }
      } catch (error) {
        if (!isRetryableFollowError(error)) {
          throw error;
        }
        const message = error && error.message ? error.message : String(error);
        const log = typeof this.logger.warn === 'function'
          ? this.logger.warn.bind(this.logger)
          : this.logger.log.bind(this.logger);
        log(`tap-writer-ordtap transient export error: ${message}; retrying in ${this.retryMs}ms`);
        await sleep(this.retryMs);
      }
    }
  }

  async maybeLogProgress(now = Date.now()) {
    if (!this.progressLogMs) return;
    if (this.lastProgressLogAt !== 0 && now - this.lastProgressLogAt < this.progressLogMs) return;
    this.lastProgressLogAt = now;
    const diagnostics = await this.diagnostics();
    this.logger.log(
      `tap-writer-ordtap progress height=${formatDiagnosticValue(diagnostics.mirrorHeight)} ` +
      `source=${formatDiagnosticValue(diagnostics.sourceHeight)} ` +
      `pending=${formatDiagnosticValue(diagnostics.pendingDeltas)} ` +
      `peers=${formatDiagnosticValue(diagnostics.peerCount)} ` +
      `network=${formatDiagnosticValue(diagnostics.network)} ` +
      `lastReorg=${formatDiagnosticValue(diagnostics.lastReorg)}`
    );
  }

  async computeExportStateDigest() {
    const hasher = createHash('sha256');
    let rowCount = 0;
    for await (const { key, value } of this.bee.createReadStream()) {
      if (isMirrorOnlyKey(key)) continue;
      digestPair(hasher, key, value);
      rowCount += 1;
    }
    return { rowCount, digest: hasher.digest('hex') };
  }

  async diagnostics() {
    const mirrorHeight = await this.currentBlock();
    const [hello, retention] = await Promise.all([
      typeof this.client.hello === 'function' ? this.client.hello().catch(() => null) : null,
      typeof this.client.retention === 'function' ? this.client.retention().catch(() => null) : null
    ]);
    const sourceHeight = numberOrNull(retention?.watermark ?? hello?.watermark);
    const reorgs = await this.readReorgs();
    const peerCount = typeof this.swarm?.connections?.size === 'number'
      ? this.swarm.connections.size
      : 0;

    return {
      sourceHeight,
      mirrorHeight,
      pendingDeltas: sourceHeight !== null && (mirrorHeight !== null || this.startBlock > 0)
        ? Math.max(0, sourceHeight - (mirrorHeight ?? this.startBlock - 1))
        : null,
      lastReorg: reorgs.length > 0 ? reorgs[reorgs.length - 1] : null,
      feedKey: this.core?.key ? b4a.toString(this.core.key, 'hex') : null,
      peerCount,
      network: hello?.network ?? null,
      exportProtocol: hello?.export_protocol ?? null
    };
  }

  async readReorgs() {
    const existing = await this.bee.get('reorgs');
    if (!existing) return [];
    try {
      const parsed = JSON.parse(existing.value);
      return Array.isArray(parsed) ? parsed : [];
    } catch (_error) {
      return [];
    }
  }
}

function numberOrNull(value) {
  if (value === null || value === undefined || value === '') return null;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : null;
}

function toNonNegativeInteger(value, label) {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new Error(`${label} must be a non-negative integer`);
  }
  return parsed;
}

function formatDiagnosticValue(value) {
  return value === null || value === undefined || value === '' ? 'unknown' : String(value);
}

function validateSnapshotRow(row) {
  if (!row || typeof row.key !== 'string' || typeof row.value !== 'string') {
    throw new Error('invalid snapshot row');
  }
}

function validateDeltaRow(row) {
  if (!row || typeof row.key !== 'string' || typeof row.op !== 'string') {
    throw new Error('invalid delta row');
  }
  if (typeof row.height !== 'number' || typeof row.sequence !== 'number') {
    throw new Error('invalid delta cursor');
  }
  if (row.op === 'put' && typeof row.value !== 'string') {
    throw new Error('put delta missing string value');
  }
  if (typeof row.row_hash !== 'string' || row.row_hash !== deltaRowHash(row)) {
    throw new Error('invalid delta row hash');
  }
}

function groupDeltaRows(rows) {
  const groups = [];
  let lastHeight = -1;
  let current = null;
  let expectedSequence = 0;

  for (const row of rows) {
    validateDeltaRow(row);
    const height = Number(row.height);
    const sequence = Number(row.sequence);
    if (height < lastHeight) {
      throw new Error('delta rows are not sorted by block');
    }
    if (height !== lastHeight) {
      current = [];
      groups.push(current);
      lastHeight = height;
      expectedSequence = 0;
    }
    if (sequence !== expectedSequence) {
      throw new Error(`non-contiguous delta sequence at block ${height}`);
    }
    current.push(row);
    expectedSequence += 1;
  }

  return groups;
}

function deltaRowHash(row) {
  const payload = JSON.stringify([
    row.height,
    row.sequence,
    row.op,
    row.key,
    row.value ?? null
  ]);
  return createHash('sha256').update(payload).digest('hex');
}

function deltaBlockDigest(rows) {
  const hasher = createHash('sha256');
  for (const row of rows) {
    hasher.update(row.row_hash);
    hasher.update('\n');
  }
  return hasher.digest('hex');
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

function rollingContribution(key, value) {
  const hasher = createHash('sha256');
  digestPair(hasher, key, value);
  return BigInt(`0x${hasher.digest('hex')}`);
}

function emptyRollingState() {
  return {
    digest: '0'.repeat(64),
    rowCount: 0
  };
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

  if (rowCount < 0) {
    throw new Error('rolling state row count underflow');
  }

  return {
    digest: value.toString(16).padStart(64, '0'),
    rowCount
  };
}

function isMirrorOnlyKey(key) {
  return key === 'block' ||
    key === 'reorgs' ||
    key.startsWith('s/') ||
    key.startsWith('mirror/');
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function isRetryableFollowError(error) {
  if (!error) return false;
  if (error.retryable === true || error.tapExportRetryable === true) return true;
  const code = String(error.code ?? '');
  if ([
    'EABORTED',
    'ECONNABORTED',
    'ECONNREFUSED',
    'ECONNRESET',
    'EPIPE',
    'ENOENT',
    'ETIMEDOUT',
    'UND_ERR_CONNECT_TIMEOUT',
    'UND_ERR_HEADERS_TIMEOUT',
    'UND_ERR_SOCKET'
  ].includes(code)) {
    return true;
  }
  const message = String(error.message ?? error).toLowerCase();
  return message === 'request aborted' ||
    message.includes('fetch failed') ||
    message.includes('socket hang up') ||
    message.includes('other side closed') ||
    message.includes('terminated');
}
