import { createExportRequest } from './transport.mjs';

const DEFAULT_TIMEOUT_MS = 60_000;

export class OrdTapExportClient {
  constructor({
    baseUrl,
    token,
    consumerId,
    fetchImpl = globalThis.fetch,
    requestImpl = null,
    timeoutMs = DEFAULT_TIMEOUT_MS
  }) {
    if (!baseUrl) throw new Error('baseUrl is required');
    if (!token) throw new Error('token is required');
    if (!consumerId) throw new Error('consumerId is required');
    if (requestImpl !== null && typeof requestImpl !== 'function') {
      throw new Error('request implementation is required');
    }

    this.token = token;
    this.consumerId = consumerId;
    this.requestImpl = requestImpl ?? createExportRequest({ baseUrl, fetchImpl });
    this.timeoutMs = timeoutMs;
  }

  async hello() {
    return this.#getJson('/r/tap/export/hello');
  }

  async snapshot({ afterKey = '', limit = 10000 } = {}) {
    const params = new URLSearchParams();
    if (afterKey) params.set('after_key', afterKey);
    params.set('limit', String(limit));
    return this.#getJson(`/r/tap/export/snapshot?${params}`);
  }

  async snapshotOpen() {
    return this.#getJson('/r/tap/export/snapshot-open');
  }

  async snapshotRead({ snapshotId, afterKey = '', limitRows = 10000, limitBytes = null } = {}) {
    if (!snapshotId) throw new Error('snapshotId is required');
    const params = new URLSearchParams();
    params.set('snapshot_id', snapshotId);
    if (afterKey) params.set('after_key', afterKey);
    params.set('limit_rows', String(limitRows));
    if (limitBytes !== null && limitBytes !== undefined) {
      params.set('limit_bytes', String(limitBytes));
    }
    return this.#getJson(`/r/tap/export/snapshot-read?${params}`);
  }

  async snapshotClose({ snapshotId } = {}) {
    const params = new URLSearchParams();
    if (snapshotId) params.set('snapshot_id', snapshotId);
    return this.#getJson(`/r/tap/export/snapshot-close?${params}`);
  }

  async stateDigest() {
    return this.#getJson('/r/tap/export/state-digest');
  }

  async retention() {
    return this.#getJson('/r/tap/export/retention');
  }

  async reorgs({ limit = 100 } = {}) {
    const params = new URLSearchParams();
    params.set('limit', String(limit));
    return this.#getJson(`/r/tap/export/reorgs?${params}`);
  }

  async blockDigest({ height }) {
    if (!Number.isSafeInteger(Number(height)) || Number(height) < 0) {
      throw new Error('height is required');
    }
    return this.#getJson(`/r/tap/export/block-digest/${Number(height)}`);
  }

  async deltas({ fromBlock = 0, fromSequence = 0, limit = 10000, limitBytes = null } = {}) {
    const params = new URLSearchParams();
    params.set('from_block', String(fromBlock));
    params.set('from_sequence', String(fromSequence));
    params.set('limit', String(limit));
    if (limitBytes !== null && limitBytes !== undefined) {
      params.set('limit_bytes', String(limitBytes));
    }
    return this.#getJson(`/r/tap/export/deltas?${params}`);
  }

  async #getJson(path) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    let response;
    try {
      response = await this.requestImpl(path, {
        headers: {
          'accept': 'application/json',
          'x-tap-export-consumer': this.consumerId,
          'x-tap-export-token': this.token
        },
        signal: controller.signal
      });
    } finally {
      clearTimeout(timer);
    }

    if (!response.ok) {
      const body = await response.text().catch(() => '');
      throw new Error(`ord-tap export request failed: ${response.status} ${body}`.trim());
    }

    return response.json();
  }
}
