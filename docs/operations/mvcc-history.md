# MVCC Version History & TTL Semantics

## MVCC History Retention & Garbage Collection

Each key stores committed `Version` entries ordered by HLC `CommitTs`. Background MVCC GC (`Engine.StartBackgroundGC`) reclaims versions older than active transaction horizons that are shadowed by a newer version.

- **GC Visibility:** `gc_collected_total` reports cumulative pruned versions on the shard. When non-zero (or history exceeds the per-query `limit`), `history_may_be_compacted: true` warns operators that older historical versions may no longer exist (`404` on compacted `version_id`).
- **Version Comparison:** `GET /api/v2/clusters/{id}/data/compare` compares byte lengths, SHA-256 checksums, deletion flags, TTL equivalence, and safe previews across any two retained versions.

## TTL State Classification

TTL expiration timestamps (`ExpiresAtNs`) are recorded deterministically inside committed Raft log entries:

| `status` | `ttl.state` | `visible_to_normal_reads` | Meaning |
|---|---|---|---|
| `present` | `none` | `true` | Committed live value with no expiration |
| `present` | `active` | `true` | Committed live value with `remaining_ms > 0` |
| `expired` | `expired_pending_cleanup` | `false` | Expiration boundary reached; hidden from `Get`/`ScanLatest`, awaiting overwrite/compaction |
| `tombstone` | `tombstone` | `false` | Explicitly deleted key with retained deletion marker |
| `missing` | `none` | `false` | Key has no retained MVCC versions |
