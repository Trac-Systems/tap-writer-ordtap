# tap-writer-ordtap

`tap-writer-ordtap` mirrors an explicitly enabled `ord-tap` export into a
classic TAP Hyperbee feed. `tap-reader` should consume the resulting feed key
without knowing that the source was `ord-tap`.

## Install

```sh
npm install
```

Use Node 20.x for deployment. The current TAP stack uses Node 20.10.0.
All Holepunch-related package versions are exact-pinned in `package.json`.

## Minimal Drop-In Run

Yes, `ord-tap` can index normally with writer export disabled and you can enable
writer export later. Start `tap-writer-ordtap` with a new storage directory the
first time it connects. It copies a full snapshot from the current `ord-tap`
tip, catches up any blocks mined during the copy, and then keeps following
automatically. No second mode switch is required.

Do not reuse an old `tap-writer-ordtap` storage directory if `ord-tap` advanced
while writer export was disabled. Export deltas are only recorded while export
is enabled, so a mirror that already has old state cannot safely fill that gap.
Use a fresh storage path and let it snapshot again. The mirror checks the
export coverage metadata returned by `ord-tap` and refuses to follow stale
delta cursors instead of advancing over an unsafe gap.

Minimal local socket setup:

```sh
# ord-tap
EXPORT_SOCKET="/tmp/ord-tap-export-mainnet.sock"
EXPORT_TOKEN="$(openssl rand -hex 32)"
ORD_TAP_WRITER_EXPORT=1 \
ORD_TAP_WRITER_EXPORT_CONSUMER_ID="mirror-mainnet-1" \
ORD_TAP_WRITER_EXPORT_TOKEN="$EXPORT_TOKEN" \
ORD_TAP_WRITER_EXPORT_ENDPOINT="unix://$EXPORT_SOCKET" \
ord --index /path/to/index.redb server --http --http-port 5555
```

```sh
# tap-writer-ordtap
ORD_TAP_EXPORT_URL="unix:///tmp/ord-tap-export-mainnet.sock" \
ORD_TAP_EXPORT_CONSUMER_ID="mirror-mainnet-1" \
ORD_TAP_EXPORT_TOKEN="$EXPORT_TOKEN" \
TAP_WRITER_ORDTAP_NETWORK="mainnet" \
TAP_WRITER_ORDTAP_STORAGE="/path/to/tap-writer-ordtap-storage" \
npm start
```

PM2 ecosystem example, saved as `ecosystem.config.js`:

```js
const EXPORT_TOKEN = 'replace-with-long-random-secret';
const EXPORT_SOCKET = '/tmp/ord-tap-export-mainnet.sock';

module.exports = {
  apps: [
    {
      name: 'ord-tap',
      cwd: '/path/to/ord-tap',
      script: '/path/to/ord-tap/target/release/ord',
      args: [
        '--index', '/path/to/ord-tap.redb',
        '--bitcoin-data-dir', '/path/to/bitcoin-data',
        'server',
        '--http-port', '5555'
      ],
      env: {
        RUST_LOG: 'info',
        RUST_BACKTRACE: '1',
        ORD_TAP_WRITER_EXPORT: '1',
        ORD_TAP_WRITER_EXPORT_CONSUMER_ID: 'mirror-mainnet-1',
        ORD_TAP_WRITER_EXPORT_TOKEN: EXPORT_TOKEN,
        ORD_TAP_WRITER_EXPORT_ENDPOINT: `unix://${EXPORT_SOCKET}`
      }
    },
    {
      name: 'tap-writer-ordtap',
      cwd: '/path/to/tap-writer-ordtap',
      script: 'src/main.mjs',
      interpreter: '/path/to/node-v20.10.0/bin/node',
      env: {
        ORD_TAP_EXPORT_URL: `unix://${EXPORT_SOCKET}`,
        ORD_TAP_EXPORT_CONSUMER_ID: 'mirror-mainnet-1',
        ORD_TAP_EXPORT_TOKEN: EXPORT_TOKEN,
        TAP_WRITER_ORDTAP_NETWORK: 'mainnet',
        TAP_WRITER_ORDTAP_STORAGE: '/path/to/tap-writer-ordtap-storage',
        TAP_WRITER_ORDTAP_START_BLOCK: '779832',
        TAP_WRITER_ORDTAP_PROGRESS_LOG_MS: '60000'
      }
    }
  ]
};
```

Start it with PM2:

```sh
pm2 start /path/to/ecosystem.config.js
pm2 logs tap-writer-ordtap
pm2 save
```

After editing the ecosystem file:

```sh
pm2 restart /path/to/ecosystem.config.js --update-env
```

Required variables are only:

- `ord-tap`: `ORD_TAP_WRITER_EXPORT=1`, `ORD_TAP_WRITER_EXPORT_CONSUMER_ID`, `ORD_TAP_WRITER_EXPORT_TOKEN`, and normally `ORD_TAP_WRITER_EXPORT_ENDPOINT`.
- `tap-writer-ordtap`: `ORD_TAP_EXPORT_URL`, `ORD_TAP_EXPORT_CONSUMER_ID`, `ORD_TAP_EXPORT_TOKEN`, and `TAP_WRITER_ORDTAP_STORAGE`.

`TAP_WRITER_ORDTAP_NETWORK` is strongly recommended so the mirror refuses to
start against the wrong chain. The other flags below are tuning/debug options,
not required for a normal drop-in mirror.
Do not commit real export tokens, local ecosystem configs, storage directories,
socket files, or operator-specific paths.

## ord-tap Requirements

The export API is disabled by default. Enable it only for a local trusted
writer process:

```sh
EXPORT_SOCKET="/tmp/ord-tap-export-mainnet.sock"
ORD_TAP_WRITER_EXPORT=1 \
ORD_TAP_WRITER_EXPORT_CONSUMER_ID="mirror-mainnet-1" \
ORD_TAP_WRITER_EXPORT_ENDPOINT="unix://$EXPORT_SOCKET" \
ORD_TAP_WRITER_EXPORT_TOKEN="replace-with-local-secret" \
ord --index /path/to/index.redb server --http --http-port 5555
```

The writer sends the consumer id as `x-tap-export-consumer` and the token as
`x-tap-export-token`. Both must match the `ord-tap` export configuration.

When `ORD_TAP_WRITER_EXPORT_ENDPOINT` is set, export routes are served only on
that local endpoint and are not mounted on the normal public HTTP server. Use a
short Unix socket path on Linux/macOS because OS socket paths have small length
limits. Windows can use `ORD_TAP_WRITER_EXPORT_ENDPOINT="npipe://./pipe/ord-tap-export-mainnet"`.
Loopback TCP fallback is `ORD_TAP_WRITER_EXPORT_ENDPOINT="tcp://127.0.0.1:39091"`.
Non-loopback TCP requires `ORD_TAP_WRITER_EXPORT_PUBLIC_BIND=1` and should not
be used for production mirrors.

## Run

```sh
ORD_TAP_EXPORT_URL="unix:///tmp/ord-tap-export-mainnet.sock" \
ORD_TAP_EXPORT_CONSUMER_ID="mirror-mainnet-1" \
ORD_TAP_EXPORT_TOKEN="replace-with-local-secret" \
TAP_WRITER_ORDTAP_STORAGE="./tap-ordtap" \
npm start
```

Useful flags:

- `ORD_TAP_EXPORT_URL` accepts `unix:///absolute/export.sock`, `http+unix:///absolute/export.sock`, `npipe://./pipe/ord-tap-export-mainnet`, `tcp://127.0.0.1:39091`, or `http://127.0.0.1:5555`.
- `ORD_TAP_EXPORT_PUBLIC_BIND=1` allows a non-loopback TCP export URL. Do not use this for production mirrors.
- `ORD_TAP_EXPORT_TIMEOUT_MS=60000` controls export request timeout.
- `TAP_WRITER_ORDTAP_DISABLE_SWARM=1` disables Hyperswarm publication for local tests.
- `TAP_WRITER_ORDTAP_ONCE=1` copies a snapshot and exits.
- `TAP_WRITER_ORDTAP_FORCE_SNAPSHOT=1` refuses to run if local state already has a `block` marker. Use a new storage path for a fresh snapshot.
- `TAP_WRITER_ORDTAP_CORE_NAME=trac-tap` controls the Hypercore name inside the storage directory. Keep the default unless you intentionally know why it must differ.
- `TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT=25000` controls snapshot page size.
- `TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT_BYTES=33554432` controls snapshot page byte size.
- `TAP_WRITER_ORDTAP_DELTA_LIMIT=50000` controls delta page size.
- `TAP_WRITER_ORDTAP_DELTA_LIMIT_BYTES=33554432` controls delta page byte size.
- `TAP_WRITER_ORDTAP_EMPTY_CATCHUP_LIMIT=1000` limits how many zero-delta blocks are advanced in one poll.
- `TAP_WRITER_ORDTAP_START_BLOCK` controls the first block the mirror may publish from. The default is `779832` for `TAP_WRITER_ORDTAP_NETWORK=mainnet` and `0` for other networks.
- `TAP_WRITER_ORDTAP_POLL_MS=5000` controls normal follow polling delay.
- `TAP_WRITER_ORDTAP_RETRY_MS=5000` controls retry delay after transient export transport failures. Digest, coverage, reorg, and missing-delta errors still stop the mirror.
- `TAP_WRITER_ORDTAP_PROGRESS_LOG_MS=60000` controls periodic progress logs. Set `0` to disable.
- `TAP_WRITER_ORDTAP_VERIFY_TIP_STATE=1` enables full Hyperbee-vs-ord-tap state digest checks when the mirror reaches the source watermark. This is intentionally optional because it scans the mirrored keyspace.
- `TAP_WRITER_ORDTAP_VERIFY_ROLLING_STATE=1` verifies the source rolling state digest after every followed block before publishing it. This is linear in the block delta rows plus current-value reads for changed keys. It requires `ORD_TAP_WRITER_EXPORT_ROLLING_STATE=1` on the source and a mirror snapshot that has rolling metadata. The source must enable rolling export before indexing/export starts, or use a fresh index/export path; ord-tap fails closed if rolling export is enabled later on an existing non-empty TAP index.
- `TAP_WRITER_ORDTAP_NETWORK=mainnet|testnet|signet|regtest` rejects startup if the export reports a different network.

Optional rolling verification uses both sides:

```sh
# ord-tap
ORD_TAP_WRITER_EXPORT_ROLLING_STATE=1

# tap-writer-ordtap
TAP_WRITER_ORDTAP_VERIFY_ROLLING_STATE=1
```

On restart, the mirror resumes from its persisted `mirror/last-delta-*` cursor.
If that cursor does not exist, it falls back to the local `block` marker instead
of recopying the full snapshot.
If the source export reports that its delta coverage starts after the persisted
cursor, startup/follow fails hard and the operator must use a fresh storage path.

## Safety Checks

The mirror fails closed before publishing rows when:

- the snapshot digest or row count does not match the source digest;
- the source digest changes between the beginning and end of snapshot bootstrap;
- a delta row hash is invalid;
- a page contains only part of a block's delta set;
- the exported block delta digest does not match the local rows;
- a skipped block is reported as having deltas that were not delivered;
- a non-reorg block gap would skip history.
- the persisted delta cursor is older than the source export coverage start.
- the source export coverage tip is behind the indexed source watermark.
- optional rolling-state verification is enabled and the per-block full-state digest does not match before publication.
- optional tip-state verification is enabled and the full mirrored keyspace digest does not match `ord-tap`.

Blocks without TAP deltas are advanced by verifying the source block digest has
zero delta rows and the empty delta digest. This keeps the reader-visible
`block` and savepoint keys current without inventing protocol rows.

The mirror stores operational cursor and block-hash keys under `mirror/*`.
These are not TAP protocol keys and are only used by the mirror process.
The reported source network and export protocol are also persisted there and
must match on restart.
