package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	kvbackup "kvstore/internal/backup"
	"kvstore/internal/client"
	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/sharding"
	"kvstore/internal/mvcc"
	"kvstore/internal/shard"
)

func newShardingAPITestServer(t *testing.T, adminSecret string, opts sharding.ServiceOptions) (http.Handler, *db.DB, *sharding.Service) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "sharding_api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	var logBuf bytes.Buffer
	logger := logging.New("error", &logBuf)

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:     4 * time.Second,
		Policy:      dataplane.NetworkPolicy{AllowLoopback: true},
		AdminSecret: adminSecret,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  2,
	})
	clSvc := cluster.NewService(d, nil)
	if opts.Logger == nil {
		opts.Logger = logger
	}
	shSvc := sharding.NewService(d, d, d, dpClient, opts)
	t.Cleanup(shSvc.Stop)

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithSharding(shSvc)
	return srv.Handler(), d, shSvc
}

func TestShardingAPI_LiveRebalance2PCBarrierRecoveryAndBackupIntegration(t *testing.T) {
	const adminSecret = "super-secret-dp-admin-key-must-never-leak-in-logs-or-db"
	ctx := context.Background()

	// Two independent real single-node Raft clusters representing shard-a and shard-b.
	shardA := startIsolatedKVCluster(t, 1, adminSecret)
	shardB := startIsolatedKVCluster(t, 1, adminSecret)
	_ = shardA.waitLeader(5 * time.Second)
	_ = shardB.waitLeader(5 * time.Second)

	// Stub an authenticated mock kvgateway endpoint capturing topology reloads & reporting 0 pending 2PC txns.
	var gwMu sync.Mutex
	var gwTopo shard.TopologySnapshot
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/cluster/topology/reload":
			var tSnap shard.TopologySnapshot
			if err := json.NewDecoder(r.Body).Decode(&tSnap); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			gwMu.Lock()
			gwTopo = tSnap
			gwMu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{"ok":true,"topology_version":%d,"strategy":%q,"shard_count":%d}`,
				tSnap.Version, tSnap.Strategy, len(tSnap.Shards))
		case "/api/v1/cluster/xtxn/pending":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"enabled":true,"pending_count":0}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gwSrv.Close()

	// Seed keys across [a..z] on shard-a via real Raft client.
	cliA := client.New([]string{shardA.addrs[1]})
	for _, kv := range [][2]string{{"alpha", "1"}, {"bravo", "2"}, {"mango", "3"}, {"zulu", "4"}} {
		if err := cliA.Put(ctx, kv[0], []byte(kv[1])); err != nil {
			t.Fatalf("cliA.Put(%s): %v", kv[0], err)
		}
	}

	h, d, shSvc := newShardingAPITestServer(t, adminSecret, sharding.ServiceOptions{
		WorkerID:       "sh-worker-1",
		LeaseTTL:       10 * time.Second,
		TxnWaitTimeout: 400 * time.Millisecond,
		DisableAsync:   true,
	})

	tokOwner, ownerID := registerAndGetToken(t, h, "sh-owner@kv.io", "SH Owner")
	tokDev, devID := registerAndGetToken(t, h, "sh-dev@kv.io", "SH Dev")
	tokOp, opID := registerAndGetToken(t, h, "sh-op@kv.io", "SH Op")
	tokOther, _ := registerAndGetToken(t, h, "sh-other@kv.io", "SH Other")

	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokOwner, `{"name":"SH Org","slug":"sh-org"}`)
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	_, _ = d.UpsertOrgMembership(ctx, org.ID, devID, rbac.RoleDeveloper)
	_, _ = d.UpsertOrgMembership(ctx, org.ID, opID, rbac.RoleOperator)
	_ = doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokOther, `{"name":"Other Org","slug":"other-org"}`)

	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tokOwner, `{"name":"SH Proj","slug":"sh-proj"}`)
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tokOwner, `{"name":"prod","kind":"production"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokOwner, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"Sharded Cluster","slug":"sh-cls","gateway_url":%q,"replication_factor":3,"desired_state":"running"}`,
		proj.ID, env.ID, gwSrv.URL,
	))
	var cls repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cls)

	// Register 3 nodes on cluster & upsert shard placements with distinct failure domains and capacity telemetry.
	n1Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/nodes", tokOwner, fmt.Sprintf(`{"raft_node_id":1,"name":"n1","tcp_addr":%q,"http_addr":%q,"role":"voter"}`, shardA.addrs[1], shardA.httpBases[1]))
	n2Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/nodes", tokOwner, fmt.Sprintf(`{"raft_node_id":2,"name":"n2","tcp_addr":%q,"http_addr":%q,"role":"voter"}`, shardB.addrs[1], shardB.httpBases[1]))
	n3Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/nodes", tokOwner, `{"raft_node_id":3,"name":"n3-unhealthy","tcp_addr":"127.0.0.1:9999","role":"voter"}`)
	var n1, n2, n3 repository.ClusterNode
	_ = json.Unmarshal(n1Res.Body.Bytes(), &n1)
	_ = json.Unmarshal(n2Res.Body.Bytes(), &n2)
	_ = json.Unmarshal(n3Res.Body.Bytes(), &n3)
	_ = doJSON(t, h, http.MethodPatch, "/api/v2/clusters/"+cls.ID+"/nodes/"+n3.ID, tokOwner, `{"name":"n3-unhealthy","role":"voter"}`)
	_, _ = d.SQL.ExecContext(ctx, `UPDATE nodes SET status = 'unreachable' WHERE id = ?`, n3.ID)

	cpu := 8.0
	mem := int64(32768)
	disk := int64(512000)
	_, _ = shSvc.UpsertPlacement(ctx, org.ID, cls.ID, repository.UpsertShardPlacementInput{
		ShardID: "shard-a", NodeID: n1.ID, RaftNodeID: 1, DesiredRole: "voter",
		FailureDomain: "az-1", CPUCapacity: &cpu, MemCapacityMB: &mem, DiskCapacityMB: &disk,
	})
	_, _ = shSvc.UpsertPlacement(ctx, org.ID, cls.ID, repository.UpsertShardPlacementInput{
		ShardID: "shard-b", NodeID: n2.ID, RaftNodeID: 2, DesiredRole: "voter", FailureDomain: "az-2",
	})

	// Register shards & publish initial v1 topology covering ["", "") on shard-a.
	if r := doJSON(t, h, http.MethodPut, "/api/v2/clusters/"+cls.ID+"/shards/shard-a", tokOwner, fmt.Sprintf(
		`{"raft_group":"shard-a","key_range_start":"","key_range_end":"","state":"active","tcp_addrs":[%q],"http_addrs":[%q]}`, shardA.addrs[1], shardA.httpBases[1],
	)); r.Code != http.StatusOK {
		t.Fatalf("upsert shard-a failed: %d %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h, http.MethodPut, "/api/v2/clusters/"+cls.ID+"/shards/shard-b", tokOwner, fmt.Sprintf(
		`{"raft_group":"shard-b","key_range_start":"","key_range_end":"","state":"creating","tcp_addrs":[%q],"http_addrs":[%q]}`, shardB.addrs[1], shardB.httpBases[1],
	)); r.Code != http.StatusOK {
		t.Fatalf("upsert shard-b failed: %d %s", r.Code, r.Body.String())
	}

	pubBody := fmt.Sprintf(`{
		"cluster_id":%q,"version":1,"strategy":"range",
		"shards":[
			{"id":"shard-a","state":"active","owner_epoch":1,"key_range":{"start_key":"","end_key":""},"tcp_addrs":[%q],"http_addrs":[%q]},
			{"id":"shard-b","state":"creating","owner_epoch":1,"key_range":{"start_key":"","end_key":""},"tcp_addrs":[%q],"http_addrs":[%q]}
		]
	}`, cls.ID, shardA.addrs[1], shardA.httpBases[1], shardB.addrs[1], shardB.httpBases[1])
	if r := doJSON(t, h, http.MethodPut, "/api/v2/clusters/"+cls.ID+"/topology", tokOwner, pubBody); r.Code != http.StatusOK {
		t.Fatalf("publish v1 topology failed: %d %s", r.Code, r.Body.String())
	}

	// 1. RBAC, Tenant Isolation & API Key scope tests.
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cls.ID+"/shards", tokOther, ""); r.Code == http.StatusOK {
		t.Fatalf("cross-tenant GET shards succeeded unexpectedly")
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/migrations", tokDev, `{"source_shard_id":"shard-a","target_shard_id":"shard-b","operator_confirmed":true}`); r.Code != http.StatusForbidden {
		t.Fatalf("developer should be denied shard:rebalance, got %d", r.Code)
	}
	roHash := security.HashToken("kvk_shard_readonly")
	if _, err := d.CreateAPIKey(ctx, org.ID, "sh-ro", "kvk_sh", roHash, []string{rbac.PermShardRead}, ownerID, nil); err != nil {
		t.Fatal(err)
	}
	roReq, _ := http.NewRequest(http.MethodPost, "/api/v2/clusters/"+cls.ID+"/placement/plan", strings.NewReader(`{"shard_id":"shard-c","replication_factor":1}`))
	roReq.Header.Set("X-API-Key", "kvk_shard_readonly")
	roReq.Header.Set("Content-Type", "application/json")
	roRec := httptest.NewRecorder()
	h.ServeHTTP(roRec, roReq)
	if roRec.Code != http.StatusForbidden {
		t.Fatalf("read-only shard API key should get 403 on placement/plan, got %d", roRec.Code)
	}

	// 2. Placement planner: respects unknown telemetry when MinCPUCores is required & rejects unhealthy n3!
	planRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/placement/plan", tokOp, `{"shard_id":"shard-c","replication_factor":1,"min_cpu_cores":4.0}`)
	if planRes.Code != http.StatusOK {
		t.Fatalf("placement plan failed: %d %s", planRes.Code, planRes.Body.String())
	}
	var plan sharding.PlacementPlan
	_ = json.Unmarshal(planRes.Body.Bytes(), &plan)
	if !plan.Feasible || len(plan.SelectedNodes) != 1 || plan.SelectedNodes[0].NodeID != n1.ID {
		t.Fatalf("expected only measured node n1 selected when min_cpu_cores=4.0, got %+v", plan)
	}

	// 3. Dry-run rebalance check.
	dryRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/rebalance/dry-run", tokOp, `{
		"source_shard_id":"shard-a","target_shard_id":"shard-b","strategy":"range","key_range_start":"m","key_range_end":""
	}`)
	if dryRes.Code != http.StatusOK {
		t.Fatalf("dry-run failed: %d %s", dryRes.Code, dryRes.Body.String())
	}
	var dry sharding.DryRunResult
	_ = json.Unmarshal(dryRes.Body.Bytes(), &dry)
	if !dry.Feasible || dry.SourceLiveKeys != 2 {
		t.Fatalf("expected feasible dry-run with 2 keys >= m (mango, zulu), got %+v", dry)
	}

	// 4. 2PC Barrier test: prepare an uncommitted 2PC intent on shard-a covering "mango" -> migration MUST block!
	if okPrep, _, err := shardA.engines[1].PrepareTxn(ctx, 888001, []mvcc.WriteOp{{Key: "mango", Value: []byte("2pc-new")}}); err != nil || !okPrep {
		t.Fatalf("PrepareTxn 888001: ok=%v err=%v", okPrep, err)
	}
	blkRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/migrations", tokOp, `{
		"source_shard_id":"shard-a","target_shard_id":"shard-b","strategy":"range",
		"key_range_start":"m","key_range_end":"","cleanup_source":true,"operator_confirmed":true,"idempotency_key":"mig-2pc-1"
	}`)
	if blkRes.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on migration start, got %d: %s", blkRes.Code, blkRes.Body.String())
	}
	var mig repository.ShardMigration
	_ = json.Unmarshal(blkRes.Body.Bytes(), &mig)
	if mig.State != repository.MigrationStateBlocked || !strings.Contains(mig.BlockedReason, "2PC") {
		t.Fatalf("expected migration blocked by unresolved 2PC intent, got %+v", mig)
	}

	// Safe cancellation works BEFORE cutover; verify replay conflict on idempotency key too.
	confRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/migrations", tokOp, `{
		"source_shard_id":"shard-b","target_shard_id":"shard-a","strategy":"range",
		"key_range_start":"m","key_range_end":"","operator_confirmed":true,"idempotency_key":"mig-2pc-1"
	}`)
	if confRes.Code != http.StatusConflict {
		t.Fatalf("expected 409 on migration idempotency payload mismatch, got %d", confRes.Code)
	}

	// Commit prepared 2PC intent -> ResumeMigration now completes end-to-end cutover!
	if _, err := shardA.engines[1].CommitPreparedTxn(ctx, 888001); err != nil {
		t.Fatalf("CommitPreparedTxn 888001: %v", err)
	}
	// Reset shard-a state from migrating -> active is handled by resume seamlessly; resume triggers full completion!
	resRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/migrations/"+mig.ID+"/resume", tokOp, `{"cleanup_source":true}`)
	if resRes.Code != http.StatusOK {
		t.Fatalf("resume migration failed: %d %s", resRes.Code, resRes.Body.String())
	}
	_ = json.Unmarshal(resRes.Body.Bytes(), &mig)
	if mig.State != repository.MigrationStateCompleted || mig.TopologyVersionTo != 2 || mig.RecordsTransferred != 2 {
		t.Fatalf("expected completed migration v2 with 2 transferred keys, got %+v", mig)
	}

	// Post-cutover cancellation MUST be rejected with 409 Conflict!
	if cRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/migrations/"+mig.ID+"/cancel", tokOwner, `{}`); cRes.Code != http.StatusConflict {
		t.Fatalf("expected 409 rejecting cancel on completed/cutover migration, got %d", cRes.Code)
	}

	// Gateway mock received live v2 Range topology: ["", "m") -> shard-a, ["m", "") -> shard-b!
	gwMu.Lock()
	gotGW := gwTopo
	gwMu.Unlock()
	if gotGW.Version != 2 || len(gotGW.Shards) != 2 {
		t.Fatalf("expected gateway reload to v2 with 2 shards, got %+v", gotGW)
	}
	if dB, err := gotGW.ResolveShard("mango"); err != nil || dB.ID != "shard-b" {
		t.Fatalf("expected post-cutover mango -> shard-b, got %+v err=%v", dB, err)
	}
	if dA, err := gotGW.ResolveShard("alpha"); err != nil || dA.ID != "shard-a" {
		t.Fatalf("expected post-cutover alpha -> shard-a, got %+v err=%v", dA, err)
	}

	// Verify destination shard-b committed BOTH migrated keys ("mango"="2pc-new", "zulu"="4") via Raft!
	cliB := client.New([]string{shardB.addrs[1]})
	if val, found, err := cliB.Get(ctx, "mango"); err != nil || !found || string(val) != "2pc-new" {
		t.Fatalf("shard-b mango got (%q, %v, %v), want 2pc-new", string(val), found, err)
	}
	if val, found, err := cliB.Get(ctx, "zulu"); err != nil || !found || string(val) != "4" {
		t.Fatalf("shard-b zulu got (%q, %v, %v), want 4", string(val), found, err)
	}

	// Verify old owner shard-a fenced >= "m" writes while allowing < "m" writes!
	if err := cliA.Put(ctx, "zulu", []byte("stale-write-should-fail")); err == nil || !strings.Contains(err.Error(), "range fenced") {
		t.Fatalf("expected shard-a fenced write on zulu to fail, got %v", err)
	}
	if err := cliA.Put(ctx, "alpha", []byte("1-ok")); err != nil {
		t.Fatalf("expected shard-a write on < m key 'alpha' to still succeed, got %v", err)
	}

	// 5. Lease expiry + crash recovery check:
	// Simulate an interrupted cutover migration prior to topology bump -> RecoverMigrations marks failed cutover_interrupted safely!
	crashMig, _, err := d.CreateMigrationIdempotent(ctx, repository.CreateMigrationInput{
		ID: "mig_crash_cutover", OrgID: org.ID, ClusterID: cls.ID,
		SourceShardID: "shard-a", TargetShardID: "shard-b", Strategy: "range",
		KeyRangeStart: "a", KeyRangeEnd: "b", TopologyVersionFrom: 2, IdempotencyKey: "crash-test-1", RequestHash: "h1",
	})
	if err != nil {
		t.Fatalf("CreateMigrationIdempotent crash probe: %v", err)
	}
	runState := repository.MigrationStateRunning
	if _, err := d.UpdateMigration(ctx, org.ID, cls.ID, crashMig.ID, repository.MigrationUpdate{
		State: &runState,
	}); err != nil {
		t.Fatal(err)
	}
	cutTrue := true
	cutState := repository.MigrationStateCuttingOver
	if _, err := d.UpdateMigration(ctx, org.ID, cls.ID, crashMig.ID, repository.MigrationUpdate{
		State: &cutState, CutoverStarted: &cutTrue, SetCutoverAt: true,
	}); err != nil {
		t.Fatal(err)
	}
	if n, rErr := shSvc.RecoverMigrations(ctx); rErr != nil || n == 0 {
		t.Fatalf("expected RecoverMigrations to reconcile crashed cutover, n=%d err=%v", n, rErr)
	}
	gotCrash, _ := d.GetMigration(ctx, org.ID, cls.ID, crashMig.ID)
	if gotCrash.State != repository.MigrationStateFailed || gotCrash.FailureCode != "cutover_interrupted" {
		t.Fatalf("expected cutover_interrupted failure state, got %+v", gotCrash)
	}

	// 6. Phase 7 + Phase 8 backup/restore integration around cutover:
	// Capture full backup of shard-b carrying topology v2 + range ["m", "") + refuse restoring with live origin identity!
	repoStore, _ := kvbackup.NewLocalObjectStore(filepath.Join(t.TempDir(), "sh-bk"))
	keysProv, _ := kvbackup.NewDevKeyProvider(nil)
	bkEng, _ := kvbackup.NewEngine(repoStore, keysProv)
	bundle, err := kvbackup.BuildExportBundleFromNode(cls.ID, org.ID, "shard-b", shardB.nodes[1], shardB.engines[1], nil)
	if err != nil {
		t.Fatalf("BuildExportBundleFromNode: %v", err)
	}
	bundle.TopologyVersion = gotGW.Version
	bundle.RoutingStrategy = string(gotGW.Strategy)
	bundle.KeyRangeStart = "m"
	bundle.OwnerEpoch = 2
	man, err := bkEng.CreateFullBackup(ctx, "bk-sh-b-v2", bundle)
	if err != nil {
		t.Fatalf("CreateFullBackup: %v", err)
	}
	if man.TopologyVersion != 2 || man.KeyRangeStart != "m" || man.OwnerEpoch != 2 {
		t.Fatalf("manifest missing Phase 8 topology metadata: %+v", man)
	}
	// Restore refusing active origin cluster identity when un-isolated!
	if _, err := bkEng.RestoreToDir(ctx, kvbackup.RestoreOptions{
		BackupID:                man.BackupID,
		Mode:                    kvbackup.ModeFullCluster,
		TargetDir:               filepath.Join(t.TempDir(), "blocked-restore"),
		OperatorConfirmed:       true,
		DisallowOriginClusterID: cls.ID,
	}); !errors.Is(err, kvbackup.ErrInvalidTarget) {
		t.Fatalf("expected ErrInvalidTarget preventing live cluster identity clash, got %v", err)
	}

	// Observability reports v2 topology & completed migration count >= 1.
	obsRes := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cls.ID+"/sharding/observability", tokOp, "")
	if obsRes.Code != http.StatusOK {
		t.Fatalf("observability failed (%d): %s", obsRes.Code, obsRes.Body.String())
	}
	var obs sharding.ObservabilitySummary
	_ = json.Unmarshal(obsRes.Body.Bytes(), &obs)
	if obs.TopologyVersion != 2 || obs.CompletedMigrations < 1 || obs.RecordsTransferred < 2 {
		t.Fatalf("unexpected sharding observability: %+v", obs)
	}
}
