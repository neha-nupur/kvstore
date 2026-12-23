# Linux systemd Deployment Guide

Deployment templates reside in `deploy/systemd/`:

- `kvnode@.service` — Parameterized Raft Data Plane unit with `TimeoutStopSec=45s`, `LimitNOFILE=65536`, `ProtectSystem=strict`, and per-node `ReadWritePaths=/var/lib/kvstore/node-%i`.
- `kvgateway.service` — Multi-shard gateway unit.
- `kvcontrol.service` — Control Plane unit ordered after `network-online.target` and `postgresql.service`.
- `kvnode.env.example` / `kvcontrol.env.example` — Explicit `EnvironmentFile` templates (`0600` owned by `kvstore:kvstore`).
- `install-systemd.sh` — Idempotent Linux installation helper (sets up dedicated `kvstore` system user and permissions).

Review and populate real TLS certificates, PostgreSQL DSNs, and HMAC/JWT/MFA/storage keys in `/etc/kvstore/*.env` prior to enabling services on Linux hosts.
