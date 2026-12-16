# KVStore Enterprise — Phase 7 Implementation Report

**Phase:** Phase 7 — Enterprise Backup, Snapshot Management, Point-in-Time Recovery & Disaster Recovery  
**Branch:** `development`  
**Base HEAD:** `8130236db634ad50c63719192f74d2eaf61a980a`  

---

## 1. Architecture Summary

Phase 7 introduces an independently verifiable Data Plane and Control Plane backup, encryption, retention, PITR, and disaster recovery architecture while keeping Data Plane Raft consensus authoritative and completely independent of Control Plane availability.

### 1.1 Data Plane Snapshot Consistency (`internal/raft`, `internal/mvcc`, `internal/storage`)
- **`applyMu` synchronization** (`internal/raft/node.go`, `apply.go`, `snapshot.go`): `TakeSnapshot()` and `Node.ExportConsistentBackupState()` acquire `applyMu` before `mu`, preventing state-machine apply interleaving between snapshot serialization (`fsm.Snapshot()`) and the post-snapshot WAL entry slice (`WALEntries`).
- **Crash-safe snapshot installation** (`internal/raft/storage.go`): `SaveSnapshot` writes an envelope (`snapshotEnvelope` with `Version=1`, gob payload bytes, and deterministic `SHA256`), validates the `.tmp` file with `Decode` + SHA-256 verification before swapping `.gob` -> `.bak` -> `.tmp` -> `.gob`, syncs files/directories, and updates `snapshot_catalog.json`. `OpenStorage` deterministically recovers interrupted `.tmp`/`.bak` swaps on restart via `recoverSnapshotFiles`.
- **Legacy compatibility:** Existing un-enveloped `snapshot.gob` files remain readable by `decodeAndVerifySnapshotBytes`.

### 1.2 Backup Engine, WAL Archival & PITR (`internal/backup`)
- **Versioned Manifest** (`internal/backup/manifest.go`): `FormatVersion = 1`, `EngineVersion = "kvstore-v1"`, covering full (`full`), incremental (`incremental`), WAL archive (`wal_archive`), and sharded cluster (`sharded_cluster`) backups, exact `SnapshotIndex`/`SnapshotTerm`, `WALStartIndex..WALEndIndex`, `WALSegments`, `Membership`, `HardState`, `HLCState`, `TransactionMeta`, `PITRBoundary`, per-artifact `PlainSHA256` & `CipherSHA256`, encryption key ID, compression metadata, and `Status = completed|incomplete`.
- **Contiguous WAL Chain & Verification** (`internal/backup/engine.go`):
  - `CreateFullBackup`, `CreateIncrementalBackup`, and `ArchiveWAL` enforce monotonic, zero-gap, non-overlapping WAL sequences (`ErrChainBroken`).
  - `VerifyBackup` and `VerifyBackupChain` fetch artifacts, verify stored size + ciphertext SHA-256, decrypt AEAD tags, bounded-decompress, verify plaintext size + SHA-256, decode `gob` payloads, and check cross-segment continuity before returning success.
- **Honest PITR Guarantees** (`internal/backup/restore.go`):
  - **Index PITR**: Exact down to committed Raft log indices `>= SnapshotIndex` and `<= MaxRecoverableIndex`.
  - **HLC PITR**: Monotonic committed log replay stopping before the first committed entry with commit HLC `> TargetHLC`. Targets earlier than the base snapshot (`TargetIndex < SnapshotIndex` or `TargetHLC < Snapshot MaxCommittedTs`) or past backed-up entries fail loudly (`ErrInvalidTarget`). Sub-commit wall-clock precision is never fabricated.
  - **2PC Transaction Semantics**: Uncommitted `opPrepare` entries present before a PITR boundary retain MVCC intents/locks without exposing dirty values to reads until `opCommitPrepared` commits.

### 1.3 Encryption, Bounded Compression & Storage (`internal/backup/crypto.go`, `internal/backup/storage.go`)
- **Authenticated Encryption**: `AES-256-GCM` with fresh 12-byte CSPRNG nonce per object and AAD binding (`backupID|artifactName|keyID`).
- **Key Management**: `KeyProvider` interface with `StaticKeyringProvider` (multi-key rotation: older backups remain decryptable after active key rotation) and explicit `NewDevKeyProvider`. External KMS integration is represented through the `KeyProvider` interface only (no live AWS/GCP/Vault KMS SDK is wired).
- **Secret Separation**: `ValidateKeySeparation` and Control Plane `Preflight()` enforce that `KVCONTROL_BACKUP_KEY_HEX` is distinct from Admin HMAC, Data Plane client, JWT, and MFA secrets.
- **Bounded Compression**: `DecompressPayloadBounded` caps decompressed output (default `128 MiB`) to defeat compressed zip bombs.
- **Storage Backends**:
  - `LocalObjectStore`: Atomic temp-write + rename, path-traversal hardened (`ValidateObjectKey` rejects `..`, backslashes, NUL bytes, leading `/`).
  - `S3CompatibleStore`: HTTP/HTTPS S3-style client with multipart upload (`Initiate` / `PutPart` / `Complete`), retry on transient `429`/`5xx`, `X-Amz-Meta-Sha256` verification, and disabled redirects (`http.ErrUseLastResponse`). Tested against a local mock S3 HTTP server (no live cloud S3 integration run).

### 1.4 Sharded Cluster Consistency Model
- `CreateShardedClusterBackup` requires every expected shard's verified backup chain plus optional 2PC gateway coordinator decision log (`coordinator.wal` fetched over Admin-HMAC `GET /api/v1/cluster/coordinator-wal` on `kvgateway`).
- **Consistency boundary documented honestly:** Each shard preserves linearizable Raft+MVCC+intent consistency, while cross-shard atomicity relies on replaying/recovering the 2PC coordinator WAL decisions alongside per-shard pending intents rather than a global pause across shards.

---

## 2. Control Plane & Operator Interfaces

- **Migration `0007_backups`** (`0007_backups.sqlite.sql`, `0007_backups.postgres.sql`): `backups`, `backup_policies`, `restore_operations`, `backup_worker_locks` with cluster-scoped idempotency unique indexes.
- **RBAC & API Keys** (`internal/controlplane/rbac/rbac.go`): Granular permissions `backup:read`, `backup:create`, `backup:verify`, `backup:policy:manage`, `backup:retention:manage`, `restore:read`, `restore:validate`, `restore:execute`.
- **Service & Scheduler** (`internal/controlplane/backup/service.go`, `internal/controlplane/db/backups.go`):
  - Idempotent backup/restore submission (payload conflict -> `409 Conflict`).
  - Fenced distributed worker locks (`AcquireBackupLock`, `RenewBackupLock` refusing expired leases, monotonically increasing `fence_token`).
  - Dependency-safe retention + dry-run preview (never deletes a full or parent backup referenced by active incrementals, sharded manifests, or in-flight restores).
  - Bounded background scheduler & periodic verifier integrated into `kvcontrol` startup/shutdown.
  - Genuine RPO/RTO observability (`measured_rpo_lag_seconds`, `rpo_breached`, `last_restore_rto_seconds`, live object-store probe alerts).
- **Standalone / Control-Plane-Independent CLI** (`cmd/kvctl/main.go`): `kvctl snapshot`, `kvctl backup export`, `kvctl backup verify`, and `kvctl restore` work directly against `kvnode` HTTP admin HMAC endpoints and local backup repositories without `kvcontrol`.
- **Frontend Console** (`web/src/pages/BackupsPage.tsx`, `ClusterDetailPage.tsx`, `IntegrationsPage.tsx`): Full `/backups` DR view, policy management, dry-run/live retention, validation-only vs confirmed isolated restore workflow, and API key scope parity.

---

## 3. Isolated Disaster Recovery & `kvctl` Examples

1. **Take an authenticated Data Plane snapshot:**
   `kvctl snapshot -http-endpoint https://127.0.0.1:8081 -admin-secret "$KVNODE_ADMIN_SECRET"`
2. **Export and encrypt a standalone full backup without `kvcontrol`:**
   `kvctl backup export -http-endpoint https://127.0.0.1:8081 -admin-secret "$KVNODE_ADMIN_SECRET" -repo ./tmp-backups -backup-id dr-001 -key-hex "$KVBACKUP_KEY_HEX"`
3. **Verify backup chain cryptographically:**
   `kvctl backup verify -repo ./tmp-backups -backup-id dr-001 -key-hex "$KVBACKUP_KEY_HEX"`
4. **Dry-run restore validation (writes nothing permanent):**
   `kvctl restore -repo ./tmp-backups -backup-id dr-001 -validate-only -key-hex "$KVBACKUP_KEY_HEX"`
5. **Restore into an isolated empty directory (never an existing live cluster dir):**
   `kvctl restore -repo ./tmp-backups -backup-id dr-001 -target-dir ./isolated-recover-node1 -node-id 1 -single-node -confirm -key-hex "$KVBACKUP_KEY_HEX"`

---

## 4. Verification Status & Honest Limitations

- **Verified locally on Windows:** Raft snapshot crash recovery + `applyMu` tests, `internal/backup` full/incremental/WAL/PITR/crypto/zip-bomb/traversal/mock-S3/sharded restore suite, `httpapi` + `dataplane` signed endpoints, Control Plane `migrations`/`db`/`rbac`/`config`/`api` end-to-end backup & restore suite, frontend `tsc --noEmit` + `vite build`, and isolated temporary binary builds (`kvnode`, `kvgateway`, `kvcontrol`, `kvctl`).
- **Pending external CI verification:** PostgreSQL migration `0007_backups` / integration run (`KVCONTROL_TEST_POSTGRES_DSN` unconfigured locally) and Linux `go test -race -count=1 ./...` remain pending execution on Linux/CI with PostgreSQL service container.
- **External Cloud Integrations:** S3 compatibility is verified only against a local `httptest` mock server; external KMS (`AWS KMS`/`GCP KMS`/`Vault`) is an interface boundary (`KeyProvider`) only.
