# Kubernetes Deployment & Operator Architecture

## Manifests, CRDs & Helm Chart

- **CRDs (`deploy/k8s/crds/crds.yaml`):** `KVStoreCluster`, `KVStoreShard`, `KVStoreNode`, `KVStoreBackup`, `KVStoreRestore`.
- **Production Manifests (`deploy/k8s/manifests/kvstore-enterprise.yaml`):** Namespace, ServiceAccount, least-privilege Role/RoleBinding, headless Raft Service, `PodDisruptionBudget` (`minAvailable: 2`), `NetworkPolicy`, non-root `StatefulSet` (`updateStrategy: OnDelete`, readiness/liveness/startup probes, anti-affinity, zone topology spread, PVCs), and `kvcontrol` `Deployment`.
- **Helm Chart (`deploy/helm/kvstore-enterprise/`):** Parameterized chart covering Data Plane StatefulSets, Gateway, Control Plane, and PDBs.

## Operator Reconciliation Foundation (`internal/k8s/operator`)

`operator.ReconcileCluster` reconciles desired replicas against authoritative observed Raft membership:
- Enforces `PodDisruptionBudget` availability before draining voters.
- Scales up by scheduling `add_learner` before promotion rather than injecting raw voters.
- Scales down by checking quorum headroom (`observedHealthy - 1 >= quorum`) and issuing voluntary leadership transfer/drain.
- Never removes `StatefulSet` PVCs automatically during ordinary teardown.
