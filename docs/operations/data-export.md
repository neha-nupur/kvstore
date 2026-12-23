# Bounded Data Export Guide

## Format & Limits

`GET /api/v2/clusters/{clusterId}/data/export` streams newline-delimited JSON (`application/x-ndjson`) with strict bounds:
- **Permission Required:** RBAC `data:export` (and offline Data Plane `dpauth` scope `data:export`). Never exposed publicly.
- **Max Export Items (`max_items`):** Default `250`, hard cap `1,000` (`explorer.MaxExportItems`).
- **Max Export Size:** Hard cap `2 MiB` (`explorer.MaxExportBytes`) plus bounded final metadata trailer line (`_meta: true`).
- **Consistency Honesty:** Single-shard linearizable or snapshot scans operate under their declared per-shard HLC boundary; multi-shard exports without a single distributed snapshot fence include explicit `partial` / `unavailable_shards` warnings in the trailer line rather than claiming cross-shard atomic point-in-time equivalence.

## Auditing

Control Plane emits `data.export.start` and `data.export.complete` audit events carrying `cluster_id`, byte size, and outcome without logging exported key/value contents.
