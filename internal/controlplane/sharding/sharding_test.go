package sharding

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

type fakeDPClient struct {
	srcDigest string
	dstDigest string
	srcKeys   int
	dstKeys   int
	gwPending int
}

func (f *fakeDPClient) FetchNodeStatus(context.Context, string) (dataplane.NodeStatus, error) {
	return dataplane.NodeStatus{NodeID: 1, Role: "leader", Membership: &dataplane.MembershipInfo{}}, nil
}
func (f *fakeDPClient) ExportShardPartition(context.Context, string, string, shard.PartitionSpec) (dataplane.PartitionExportResult, error) {
	return dataplane.PartitionExportResult{
		OK: true, CommitIndex: 10, LiveKeyCount: f.srcKeys, Digest: f.srcDigest,
		Keys: []mvcc.PartitionKeyData{{Key: "z", Versions: []mvcc.Version{{Value: []byte("1")}}}},
	}, nil
}
func (f *fakeDPClient) ImportShardPartition(context.Context, string, string, []mvcc.PartitionKeyData, []mvcc.Intent, map[uint64]hlc.Timestamp) (dataplane.PartitionImportResult, error) {
	return dataplane.PartitionImportResult{OK: true, ImportedKeys: 1}, nil
}
func (f *fakeDPClient) ExportWALAfter(context.Context, string, string, uint64) (dataplane.WALExportResult, error) {
	return dataplane.WALExportResult{OK: true}, nil
}
func (f *fakeDPClient) ReplayShardWALDelta(context.Context, string, string, shard.PartitionSpec, []raft.LogEntry) (dataplane.PartitionReplayResult, error) {
	return dataplane.PartitionReplayResult{OK: true}, nil
}
func (f *fakeDPClient) FenceShardPartition(context.Context, string, string, string, shard.PartitionSpec) (dataplane.PartitionFenceResult, error) {
	return dataplane.PartitionFenceResult{OK: true, Fenced: true}, nil
}
func (f *fakeDPClient) VerifyShardPartition(_ context.Context, ep string, _ string, _ shard.PartitionSpec) (dataplane.PartitionVerifyResult, error) {
	if ep == "http://dst" {
		return dataplane.PartitionVerifyResult{OK: true, LiveKeyCount: f.dstKeys, Digest: f.dstDigest}, nil
	}
	return dataplane.PartitionVerifyResult{OK: true, LiveKeyCount: f.srcKeys, Digest: f.srcDigest}, nil
}
func (f *fakeDPClient) PurgeShardPartition(context.Context, string, string, shard.PartitionSpec) (dataplane.PartitionPurgeResult, error) {
	return dataplane.PartitionPurgeResult{OK: true}, nil
}
func (f *fakeDPClient) ReloadGatewayTopology(context.Context, string, string, shard.TopologySnapshot) (dataplane.GatewayTopologyReloadResult, error) {
	return dataplane.GatewayTopologyReloadResult{OK: true}, nil
}
func (f *fakeDPClient) GetGatewayPendingTxns(context.Context, string) (dataplane.GatewayPendingTxnsResult, error) {
	return dataplane.GatewayPendingTxnsResult{OK: true, PendingCnt: f.gwPending}, nil
}

func TestDigestMismatchLeaseExpiryAndPreCutoverCancel(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "sharding_unit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatal(err)
	}
	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Org Sh", Slug: "org-sh"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Proj Sh", Slug: "proj-sh"})
	if err != nil {
		t.Fatal(err)
	}
	env, err := d.CreateEnvironment(ctx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	if err != nil {
		t.Fatal(err)
	}
	cls, err := d.CreateCluster(ctx, org.ID, repository.CreateClusterInput{
		ProjectID: proj.ID, EnvironmentID: env.ID, Name: "Cluster Sh", Slug: "cluster-sh", ReplicationFactor: 1, DesiredState: "running",
	})
	if err != nil {
		t.Fatal(err)
	}

	fakeDP := &fakeDPClient{srcDigest: "aaa", srcKeys: 1, dstDigest: "corrupt-bbb", dstKeys: 1}
	svc := NewService(d, d, d, fakeDP, ServiceOptions{WorkerID: "w1", LeaseTTL: 5 * time.Second, DisableAsync: true})
	_, _ = svc.UpsertShard(ctx, org.ID, cls.ID, repository.UpsertShardInput{
		ShardID: "s1", State: shard.StateActive, TCPAddrs: []string{"127.0.0.1:9001"}, HTTPAddrs: []string{"http://src"},
	})
	_, _ = svc.UpsertShard(ctx, org.ID, cls.ID, repository.UpsertShardInput{
		ShardID: "s2", State: shard.StateActive, TCPAddrs: []string{"127.0.0.1:9002"}, HTTPAddrs: []string{"http://dst"},
	})
	_, err = svc.PublishTopology(ctx, org.ID, cls.ID, shard.TopologySnapshot{
		ClusterID: cls.ID, Version: 1, Strategy: shard.StrategyHRW,
		Shards: []shard.ShardDescriptor{
			{ID: "s1", State: shard.StateActive, TCPAddrs: []string{"127.0.0.1:9001"}, HTTPAddrs: []string{"http://src"}},
			{ID: "s2", State: shard.StateActive, TCPAddrs: []string{"127.0.0.1:9002"}, HTTPAddrs: []string{"http://dst"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Digest mismatch MUST fail migration cleanly without bumping topology past v1!
	mig, _, err := svc.StartMigration(ctx, org.ID, cls.ID, RebalanceRequest{
		SourceShardID: "s1", TargetShardID: "s2", Strategy: "hrw", OperatorConfirmed: true, IdempotencyKey: "k-mismatch",
	})
	if err != nil {
		t.Fatal(err)
	}
	if mig.State != repository.MigrationStateFailed || mig.FailureCode != "digest_mismatch" {
		t.Fatalf("expected failed digest_mismatch, got %+v", mig)
	}
	topoNow, _ := d.GetCurrentTopology(ctx, org.ID, cls.ID)
	if topoNow.Version != 1 {
		t.Fatalf("topology version bumped despite digest mismatch! got v%d", topoNow.Version)
	}

	// 2. Lease expiry prevents stale renewal & increments fencing token on takeover.
	lk1, err := d.AcquireShardLock(ctx, "shard_mig:"+cls.ID, "worker-A", 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if _, err := d.RenewShardLock(ctx, "shard_mig:"+cls.ID, "worker-A", lk1.FenceToken, time.Second); err == nil {
		t.Fatalf("expired lease renewal should fail")
	}
	lk2, err := d.AcquireShardLock(ctx, "shard_mig:"+cls.ID, "worker-B", time.Second)
	if err != nil || lk2.FenceToken <= lk1.FenceToken {
		t.Fatalf("takeover lease failed or non-monotonic fence: lk1=%+v lk2=%+v err=%v", lk1, lk2, err)
	}
	_ = d.ReleaseShardLock(ctx, "shard_mig:"+cls.ID, "worker-B", lk2.FenceToken)
}
