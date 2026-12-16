# Deployment Overview

KVStore Enterprise supports multiple deployment topologies depending on scale and environment:

## Supported Topologies

1. **Local Binary Development:** Run `kvnode`, `kvgateway`, and `kvcontrol` directly on localhost with SQLite Control Plane storage (`KVCONTROL_DEV_MODE=true`). See [Developer Setup](../development/setup.md).
2. **Containerized Multi-Shard Stack (Docker & Docker Compose):** Run isolated Data Plane shards, `kvgateway`, `kvcontrol` with PostgreSQL, and web UI in containers under `deploy/docker/`.
3. **Kubernetes / Helm Deployment:** Deploy stateful Raft node pools (`StatefulSet` + PVCs + PodDisruptionBudgets) alongside stateless Gateway and Control Plane deployments under `deploy/k8s/` and `deploy/helm/`.
4. **Linux `systemd` Services:** Run hardened system services under dedicated service users with explicit `EnvironmentFile` and storage mounts under `deploy/systemd/`.

## Operational Principles

- **Authoritative Raft State:** Deployment templates must preserve persistent Raft WAL and snapshot directories across restarts. Never remove a voter without first draining leadership/membership cleanly.
- **Production Secrets Injection:** Supply `KVCONTROL_JWT_SECRET`, `KVCONTROL_MFA_ENC_KEY`, `KVNODE_ADMIN_SECRET`, PostgreSQL credentials, and KMS configuration through environment files or secret managers rather than committed manifests.
