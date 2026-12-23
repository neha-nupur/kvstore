# Data Query Consistency & Pagination Model

## Supported Consistency Modes

| Mode | Guarantee | Execution Path | Pagination Cursor Model |
|---|---|---|---|
| `linearizable` (default) | Reads committed state up to Raft leader `ReadIndex` (`WaitApplied`) | Routed through Raft leader via `LinearizableReadIndex` | `topology_bound_linearizable_key_cursor` / `topology_bound_multi_shard_key_cursor` |
| `snapshot` | Consistent against local replica's MVCC state at fixed `as_of` HLC timestamp | Reads local replica MVCC store at fixed `AsOf` | `mvcc_snapshot_timestamp_cursor` |
| `local` | Best-effort local replica applied state without leader confirmation | Reads local `mvcc.Store` directly | `best_effort_live_scan` |
| `historical` | Exact committed version lookup (`version_id` = `<phys>-<log>-<node>`) | Reads retained committed version in `Store.data` | N/A (single version lookup) |

## Cursor Validation Invariants

Pagination cursors produced by `internal/explorer.EncodeCursor` are HMAC-signed, expire after 5 minutes (`DefaultCursorTTL`), and bind strictly to:
- Query filter parameters (`Prefix`, `StartKey`, `EndKey`, `IncludeStart`, `IncludeEnd`)
- Consistency mode (`Consistency` cannot silently switch between pages)
- Gateway `TopologyVersion` (a shard topology bump mid-scan returns `409 cursor_topology_changed`)

## Uncommitted Data & Visibility

- Uncommitted cross-shard 2PC intents (`Store.intents`) hold write locks in `keyLocks` and are **never** exposed as readable values or versions in `InspectKey`, `QueryKeys`, or `InspectKeyVersion`.
- `has_pending_intent: true` and sanitized `TransactionInspection` metadata indicate lock activity without leaking tentative writes.
