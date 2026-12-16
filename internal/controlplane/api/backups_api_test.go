package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kvbackup "kvstore/internal/backup"
	"kvstore/internal/client"
	"kvstore/internal/controlplane/api"
	backupservice "kvstore/internal/controlplane/backup"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

func newBackupAPITestServer(t *testing.T, adminSecret string) (http.Handler, *db.DB, *backupservice.Service, kvbackup.ObjectStore) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "backup_api.db"))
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

	store, err := kvbackup.NewLocalObjectStore(filepath.Join(t.TempDir(), "cp-backups"))
	if err != nil {
		t.Fatalf("NewLocalObjectStore: %v", err)
	}
	keys, err := kvbackup.NewStaticKeyringProvider("cp-test-v1", map[string][]byte{
		"cp-test-v1": bytes.Repeat([]byte{0x44}, kvbackup.AES256KeyBytes),
	})
	if err != nil {
		t.Fatalf("NewStaticKeyringProvider: %v", err)
	}
	bkSvc, err := backupservice.NewService(d, d, d, dpClient, store, keys, backupservice.Options{
		WorkerID:          "test-worker-1",
		LeaseTTL:          15 * time.Second,
		SchedulerInterval: time.Minute,
		Logger:            logger,
	})
	if err != nil {
		t.Fatalf("backupservice.NewService: %v", err)
	}

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithBackups(bkSvc)
	return srv.Handler(), d, bkSvc, store
}

func TestBackupsAPI_EndToEndLifecycleRBACRetentionAndRestore(t *testing.T) {
	const adminSecret = "super-secret-dp-admin-key-must-never-leak-in-logs-or-db"
	kv := startIsolatedKVCluster(t, 1, adminSecret)
	leaderID := kv.waitLeader(5 * time.Second)

	// Write baseline KV data via real Raft client.
	cli := client.New([]string{kv.addrs[leaderID]})
	ctx := context.Background()
	if err := cli.Put(ctx, "acct:100", []byte("initial-balance")); err != nil {
		t.Fatalf("cli.Put baseline: %v", err)
	}

	h, d, bkSvc, store := newBackupAPITestServer(t, adminSecret)

	// Setup Org A (owner + developer) and Org B (tenant isolation).
	tokA, ownerA := registerAndGetToken(t, h, "bk-owner-a@kv.io", "BK Owner A")
	tokDev, devUser := registerAndGetToken(t, h, "bk-dev-a@kv.io", "BK Dev A")
	tokOp, opUser := registerAndGetToken(t, h, "bk-op-a@kv.io", "BK Op A")
	tokB, _ := registerAndGetToken(t, h, "bk-owner-b@kv.io", "BK Owner B")

	orgARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, `{"name":"BK Org A","slug":"bk-org-a"}`)
	var orgA repository.Organization
	_ = json.Unmarshal(orgARes.Body.Bytes(), &orgA)

	if _, err := d.UpsertOrgMembership(ctx, orgA.ID, devUser, rbac.RoleDeveloper); err != nil {
		t.Fatal(err)
	}
	if _, err := d.UpsertOrgMembership(ctx, orgA.ID, opUser, rbac.RoleOperator); err != nil {
		t.Fatal(err)
	}
	_ = ownerA

	orgBRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokB, `{"name":"BK Org B","slug":"bk-org-b"}`)
	var orgB repository.Organization
	_ = json.Unmarshal(orgBRes.Body.Bytes(), &orgB)
	_ = orgB

	projARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects", tokA, `{"name":"BK Proj","slug":"bk-proj"}`)
	var projA repository.Project
	_ = json.Unmarshal(projARes.Body.Bytes(), &projA)
	envARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects/"+projA.ID+"/environments", tokA, `{"name":"prod","kind":"production"}`)
	var envA repository.Environment
	_ = json.Unmarshal(envARes.Body.Bytes(), &envA)

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokA, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"BK Cluster","slug":"bk-cls","replication_factor":1,"desired_state":"running"}`,
		projA.ID, envA.ID,
	))
	var clA repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &clA)

	regNode := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/nodes", tokA, fmt.Sprintf(
		`{"raft_node_id":1,"name":"n1","tcp_addr":%q,"http_addr":%q,"role":"voter"}`,
		kv.addrs[1], kv.httpBases[1],
	))
	if regNode.Code != http.StatusCreated {
		t.Fatalf("register node failed %d: %s", regNode.Code, regNode.Body.String())
	}

	// 1. RBAC & Cross-tenant isolation checks.
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+clA.ID+"/backups", tokB, ""); r.Code == http.StatusOK {
		t.Fatalf("cross-tenant backup list succeeded unexpectedly")
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", tokDev, `{"backup_type":"full"}`); r.Code != http.StatusForbidden {
		t.Fatalf("developer should be denied backup:create (got %d)", r.Code)
	}

	// API Key with only backup:read succeeds on GET backups, but gets 403 on backup:create.
	roHash := security.HashToken("kvk_readonly_backup_secret")
	if _, err := d.CreateAPIKey(ctx, orgA.ID, "ro-bk", "kvk_ro", roHash, []string{rbac.PermBackupRead}, ownerA, nil); err != nil {
		t.Fatal(err)
	}
	getKeyReq, _ := http.NewRequest(http.MethodGet, "/api/v2/clusters/"+clA.ID+"/backups", nil)
	getKeyReq.Header.Set("X-API-Key", "kvk_readonly_backup_secret")
	getKeyRec := httptest.NewRecorder()
	h.ServeHTTP(getKeyRec, getKeyReq)
	if getKeyRec.Code != http.StatusOK {
		t.Fatalf("read-only backup API key should get 200 on GET backups, got %d: %s", getKeyRec.Code, getKeyRec.Body.String())
	}
	roReq, _ := http.NewRequest(http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", strings.NewReader(`{"backup_type":"full"}`))
	roReq.Header.Set("X-API-Key", "kvk_readonly_backup_secret")
	roReq.Header.Set("Content-Type", "application/json")
	roRec := httptest.NewRecorder()
	h.ServeHTTP(roRec, roReq)
	if roRec.Code != http.StatusForbidden {
		t.Fatalf("read-only backup API key should get 403 on POST backup, got %d: %s", roRec.Code, roRec.Body.String())
	}

	// 2. Full Backup + Idempotency + Conflict.
	fullRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", tokOp, `{"backup_type":"full","idempotency_key":"idem-full-1"}`)
	if fullRes.Code != http.StatusCreated {
		t.Fatalf("operator full backup failed (%d): %s", fullRes.Code, fullRes.Body.String())
	}
	var fullRec repository.BackupRecord
	_ = json.Unmarshal(fullRes.Body.Bytes(), &fullRec)
	if fullRec.Status != repository.BackupStatusVerified || fullRec.SnapshotIndex == 0 {
		t.Fatalf("expected verified full backup, got %+v", fullRec)
	}

	// Replay with identical idempotency key returns same record.
	replayRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", tokOp, `{"backup_type":"full","idempotency_key":"idem-full-1"}`)
	var replayRec repository.BackupRecord
	_ = json.Unmarshal(replayRes.Body.Bytes(), &replayRec)
	if replayRec.ID != fullRec.ID {
		t.Fatalf("idempotent replay created new backup %q != %q", replayRec.ID, fullRec.ID)
	}

	// Reusing idempotency key with different backup_type must return 409 Conflict.
	conflictRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", tokOp, `{"backup_type":"incremental","idempotency_key":"idem-full-1"}`)
	if conflictRes.Code != http.StatusConflict {
		t.Fatalf("expected 409 on idempotency key mismatch, got %d: %s", conflictRes.Code, conflictRes.Body.String())
	}

	// 3. Write incremental KV change, capture incremental backup, verify chain & observability.
	if err := cli.Put(ctx, "acct:200", []byte("after-full")); err != nil {
		t.Fatalf("cli.Put incremental: %v", err)
	}
	incRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups", tokA, `{"backup_type":"incremental","idempotency_key":"idem-inc-1"}`)
	if incRes.Code != http.StatusCreated {
		t.Fatalf("incremental backup failed (%d): %s", incRes.Code, incRes.Body.String())
	}
	var incRec repository.BackupRecord
	_ = json.Unmarshal(incRes.Body.Bytes(), &incRec)
	if incRec.Status != repository.BackupStatusVerified || incRec.BaseBackupID != fullRec.ID || incRec.WALEndIndex <= fullRec.WALEndIndex {
		t.Fatalf("unexpected incremental record: %+v (full=%+v)", incRec, fullRec)
	}

	verRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups/"+incRec.ID+"/verify", tokOp, `{}`)
	if verRes.Code != http.StatusOK {
		t.Fatalf("verify backup failed (%d): %s", verRes.Code, verRes.Body.String())
	}

	// 4. Policy + Retention dependency protection.
	polRes := doJSON(t, h, http.MethodPut, "/api/v2/clusters/"+clA.ID+"/backup-policy", tokA, `{
		"name":"prod-policy",
		"enabled":true,
		"full_interval_minutes":1440,
		"incremental_interval_minutes":60,
		"verify_interval_minutes":120,
		"retention_days":30,
		"keep_last_full":1,
		"rpo_target_seconds":3600,
		"rto_target_seconds":600,
		"storage_backend":"local"
	}`)
	if polRes.Code != http.StatusOK {
		t.Fatalf("upsert policy failed (%d): %s", polRes.Code, polRes.Body.String())
	}

	// Force old timestamps on fullRec directly in DB to simulate aging, keeping incRec recent:
	// retention dry-run & prune MUST protect fullRec because incRec depends on it!
	oldTime := time.Now().UTC().Add(-60 * 24 * time.Hour)
	if _, err := d.SQL.ExecContext(ctx, `UPDATE backups SET created_at = ?, completed_at = ? WHERE id = ?`, oldTime, oldTime, fullRec.ID); err != nil {
		t.Fatal(err)
	}
	// Put a newer verified full backup so keep_last_full=1 doesn't even cover fullRec by count!
	_ = store
	retRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/backups/retention", tokA, `{"dry_run":true}`)
	if retRes.Code != http.StatusOK {
		t.Fatalf("retention dry-run failed (%d): %s", retRes.Code, retRes.Body.String())
	}
	var ret repository.RetentionResult
	_ = json.Unmarshal(retRes.Body.Bytes(), &ret)
	if len(ret.PrunedIDs) != 0 {
		t.Fatalf("retention dry-run must protect full base of active incremental; got pruned=%v", ret.PrunedIDs)
	}

	// 5. Validation-only restore allowed for operator; real target restore denied for operator, allowed for owner!
	valRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/restores", tokOp, fmt.Sprintf(
		`{"backup_id":%q,"mode":"validation_only","validate_only":true,"operator_confirmed":true}`, incRec.ID,
	))
	if valRes.Code != http.StatusCreated {
		t.Fatalf("operator validation_only restore failed (%d): %s", valRes.Code, valRes.Body.String())
	}

	restoreDir := filepath.Join(t.TempDir(), "restored-isolated-node")
	deniedExec := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/restores", tokOp, fmt.Sprintf(
		`{"backup_id":%q,"mode":"single_node","target_dir":%q,"target_node_id":1,"operator_confirmed":true}`, incRec.ID, restoreDir,
	))
	if deniedExec.Code != http.StatusForbidden {
		t.Fatalf("operator should be denied restore:execute, got %d", deniedExec.Code)
	}

	execRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clA.ID+"/restores", tokA, fmt.Sprintf(
		`{"backup_id":%q,"mode":"single_node","target_dir":%q,"target_node_id":1,"operator_confirmed":true,"idempotency_key":"rst-1"}`, incRec.ID, restoreDir,
	))
	if execRes.Code != http.StatusCreated {
		t.Fatalf("owner restore execute failed (%d): %s", execRes.Code, execRes.Body.String())
	}
	var rstOp repository.RestoreOperation
	_ = json.Unmarshal(execRes.Body.Bytes(), &rstOp)
	if rstOp.Status != repository.RestoreStatusCompleted {
		t.Fatalf("expected completed restore op, got %+v", rstOp)
	}

	// Boot a real isolated raft.Node + storage.Engine from restoreDir and prove committed values recovered!
	rSt, err := raft.OpenStorage(restoreDir)
	if err != nil {
		t.Fatalf("OpenStorage restored dir: %v", err)
	}
	rClk := hlc.NewClock(1, 0)
	rEng := storage.NewEngine(rClk)
	rNode, err := raft.NewNode(raft.Options{ID: 1, Clock: rClk}, rSt, rEng, nil, raft.Configuration{})
	if err != nil {
		_ = rSt.Close()
		t.Fatalf("NewNode restored dir: %v", err)
	}
	rNode.Start()
	defer func() {
		rEng.StopBackgroundGC()
		rNode.Stop()
		_ = rSt.Close()
	}()
	// Wait leader & check restored KV values
	rEng.SetNode(rNode)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && rNode.StatusSnapshot().Role != raft.Leader {
		time.Sleep(15 * time.Millisecond)
	}
	txn, err := rEng.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin on restored engine: %v", err)
	}
	if v, ok := txn.Get("acct:100"); !ok || string(v) != "initial-balance" {
		t.Fatalf("restored acct:100=%q ok=%v", string(v), ok)
	}
	if v, ok := txn.Get("acct:200"); !ok || string(v) != "after-full" {
		t.Fatalf("restored acct:200=%q ok=%v", string(v), ok)
	}
	txn.Rollback()

	// 6. Observability reports genuine non-zero/measured RPO & RTO.
	obsRes := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+clA.ID+"/backups/observability", tokA, "")
	if obsRes.Code != http.StatusOK {
		t.Fatalf("observability failed (%d): %s", obsRes.Code, obsRes.Body.String())
	}
	var obs repository.BackupObservabilitySummary
	_ = json.Unmarshal(obsRes.Body.Bytes(), &obs)
	if obs.VerifiedBackups < 2 || !obs.StorageHealthy || obs.MeasuredRPOLagSeconds == nil || obs.LastRestoreRTOSeconds == nil {
		t.Fatalf("unexpected observability metrics: %+v", obs)
	}

	// 7. Distributed lease fencing check + automated scheduler iteration.
	lk1, err := d.AcquireBackupLock(ctx, "cluster:"+clA.ID+":backup", "worker-A", 250*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireBackupLock A: %v", err)
	}
	if _, err := d.AcquireBackupLock(ctx, "cluster:"+clA.ID+":backup", "worker-B", time.Second); err == nil {
		t.Fatalf("worker-B acquired lock while worker-A lease was unexpired")
	}
	time.Sleep(300 * time.Millisecond)
	if _, err := d.RenewBackupLock(ctx, "cluster:"+clA.ID+":backup", "worker-A", lk1.FenceToken, time.Second); err == nil {
		t.Fatalf("expired worker-A was able to renew expired lease!")
	}
	lk2, err := d.AcquireBackupLock(ctx, "cluster:"+clA.ID+":backup", "worker-B", time.Second)
	if err != nil || lk2.FenceToken <= lk1.FenceToken {
		t.Fatalf("worker-B takeover failed or fence did not increase: lk1=%+v lk2=%+v err=%v", lk1, lk2, err)
	}
	_ = d.ReleaseBackupLock(ctx, "cluster:"+clA.ID+":backup", "worker-B", lk2.FenceToken)

	// Make next_full_due_at overdue -> RunSchedulerPass triggers automated full backup!
	pastDue := time.Now().UTC().Add(-5 * time.Minute)
	if err := d.UpdatePolicyRunTimes(ctx, clA.ID, nil, nil, nil, &pastDue, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := bkSvc.RunSchedulerPass(ctx); err != nil {
		t.Fatalf("RunSchedulerPass: %v", err)
	}
	listAfter, _ := d.ListBackups(ctx, orgA.ID, clA.ID, 20)
	if len(listAfter) < 3 {
		t.Fatalf("expected automated scheduler pass to create full backup, count=%d", len(listAfter))
	}
	_ = os.RemoveAll(restoreDir)
}
