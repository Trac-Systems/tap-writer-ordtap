# tap-writer-ordtap

`tap-writer-ordtap` mirrors an explicitly enabled `ord-tap` export into a
classic TAP Hyperbee feed. `tap-reader` should consume the resulting feed key
without knowing that the source was `ord-tap`.

## Install

```sh
npm install
```

All Holepunch-related package versions are exact-pinned in `package.json`.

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
- `TAP_WRITER_ORDTAP_DISABLE_SWARM=1` disables Hyperswarm publication for local tests.
- `TAP_WRITER_ORDTAP_ONCE=1` copies a snapshot and exits.
- `TAP_WRITER_ORDTAP_FORCE_SNAPSHOT=1` refuses to run if local state already has a `block` marker. Use a new storage path for a fresh snapshot.
- `TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT=25000` controls snapshot page size.
- `TAP_WRITER_ORDTAP_SNAPSHOT_LIMIT_BYTES=33554432` controls snapshot page byte size.
- `TAP_WRITER_ORDTAP_DELTA_LIMIT=50000` controls delta page size.
- `TAP_WRITER_ORDTAP_DELTA_LIMIT_BYTES=33554432` controls delta page byte size.
- `TAP_WRITER_ORDTAP_EMPTY_CATCHUP_LIMIT=1000` limits how many zero-delta blocks are advanced in one poll.
- `TAP_WRITER_ORDTAP_VERIFY_TIP_STATE=1` enables full Hyperbee-vs-ord-tap state digest checks when the mirror reaches the source watermark. This is intentionally optional because it scans the mirrored keyspace.
- `TAP_WRITER_ORDTAP_NETWORK=mainnet|testnet|signet|regtest` rejects startup if the export reports a different network.

On restart, the mirror resumes from its persisted `mirror/last-delta-*` cursor.
If that cursor does not exist, it falls back to the local `block` marker instead
of recopying the full snapshot.

## Safety Checks

The mirror fails closed before publishing rows when:

- the snapshot digest or row count does not match the source digest;
- the source digest changes between the beginning and end of snapshot bootstrap;
- a delta row hash is invalid;
- a page contains only part of a block's delta set;
- the exported block delta digest does not match the local rows;
- a skipped block is reported as having deltas that were not delivered;
- a non-reorg block gap would skip history.
- optional tip-state verification is enabled and the full mirrored keyspace digest does not match `ord-tap`.

Blocks without TAP deltas are advanced by verifying the source block digest has
zero delta rows and the empty delta digest. This keeps the reader-visible
`block` and savepoint keys current without inventing protocol rows.

The mirror stores operational cursor and block-hash keys under `mirror/*`.
These are not TAP protocol keys and are only used by the mirror process.
The reported source network and export protocol are also persisted there and
must match on restart.
