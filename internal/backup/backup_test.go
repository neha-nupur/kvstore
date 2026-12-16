package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

func testKeyring(t *testing.T, active string) *StaticKeyringProvider {
	t.Helper()
	k1 := bytes.Repeat([]byte{0x11}, AES256KeyBytes)
	k2 := bytes.Repeat([]byte{0x22}, AES256KeyBytes)
	kp, err := NewStaticKeyringProvider(active, map[string][]byte{
		"key-v1": k1,
		"key-v2": k2,
	})
	if err != nil {
		t.Fatalf("NewStaticKeyringProvider: %v", err)
	}
	return kp
}

type localTransport struct{}

func (localTransport) RequestVote(context.Context, raft.NodeID, string, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return &raft.RequestVoteReply{}, nil
}
func (localTransport) AppendEntries(context.Context, raft.NodeID, string, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return &raft.AppendEntriesReply{}, nil
}
func (localTransport) InstallSnapshot(context.Context, raft.NodeID, string, *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return &raft.InstallSnapshotReply{}, nil
}
func (localTransport) TimeoutNow(context.Context, raft.NodeID, string, *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return &raft.TimeoutNowReply{}, nil
}

func startTestRaftNode(t *testing.T, dir string, nodeID uint64) (*raft.Node, *storage.Engine) {
	t.Helper()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clk := hlc.NewClock(nodeID, 0)
	eng := storage.NewEngine(clk)
	cfg := raft.NewConfiguration(map[raft.NodeID]string{raft.NodeID(nodeID): "127.0.0.1:0"})
	opts := raft.Options{
		ID:                 raft.NodeID(nodeID),
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}
	node, err := raft.NewNode(opts, st, eng, localTransport{}, cfg)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	t.Cleanup(func() {
		eng.StopBackgroundGC()
		node.Stop()
		_ = st.Close()
	})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if snap := node.StatusSnapshot(); snap.Role == raft.Leader {
			return node, eng
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("single node %d did not elect itself leader", nodeID)
	return nil, nil
}

func commitKV(t *testing.T, eng *storage.Engine, key, val string) hlc.Timestamp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	txn, err := eng.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin(%s): %v", key, err)
	}
	txn.Put(key, []byte(val))
	ts, err := txn.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit(%s): %v", key, err)
	}
	return ts
}

func readKV(t *testing.T, eng *storage.Engine, key string) (string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	txn, err := eng.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin read(%s): %v", key, err)
	}
	defer txn.Rollback()
	v, ok := txn.Get(key)
	if !ok {
		return "", false
	}
	return string(v), true
}

func TestFullIncrementalBackupAndPITRRecovery(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src-node")
	node, eng := startTestRaftNode(t, srcDir, 1)

	ts1 := commitKV(t, eng, "k1", "v1")
	_ = ts1

	// Full backup captures baseline state (before trailing WAL writes).
	bundle, err := BuildExportBundleFromNode("cluster-1", "org-1", "shard-a", node, eng, []byte("coord-v1"))
	if err != nil {
		t.Fatalf("BuildExportBundleFromNode: %v", err)
	}

	backupStore, err := NewLocalObjectStore(filepath.Join(t.TempDir(), "backup-repo"))
	if err != nil {
		t.Fatalf("NewLocalObjectStore: %v", err)
	}
	engine, err := NewEngine(backupStore, testKeyring(t, "key-v1"))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	fullManifest, err := engine.CreateFullBackup(ctx, "bk-full-1", bundle)
	if err != nil {
		t.Fatalf("CreateFullBackup: %v", err)
	}
	if fullManifest.SnapshotIndex == 0 || fullManifest.Status != ManifestCompleted {
		t.Fatalf("unexpected full manifest: %+v", fullManifest)
	}

	// Commit k2 (single-shard) + prepare uncommitted txn 9001 + commit txn 9002 after PITR boundary.
	ts2 := commitKV(t, eng, "k2", "v2")
	time.Sleep(2 * time.Millisecond)

	// Incomplete 2PC prepare (must never become visible if uncommitted at cutoff!).
	okPrep, conflicts, err := eng.PrepareTxn(ctx, 9001, []mvcc.WriteOp{{Key: "k_uncommitted", Value: []byte("secret-draft")}})
	if err != nil || !okPrep || len(conflicts) > 0 {
		t.Fatalf("PrepareTxn 9001 failed: ok=%v conflicts=%v err=%v", okPrep, conflicts, err)
	}

	ts3 := commitKV(t, eng, "k3", "v3")
	_, afterK2Idx, _ := node.CommittedEntriesAfter(fullManifest.WALEndIndex)
	_ = afterK2Idx

	entries, _, _ := node.CommittedEntriesAfter(fullManifest.WALEndIndex)
	if len(entries) < 3 {
		t.Fatalf("expected >= 3 committed entries after full backup, got %d", len(entries))
	}
	// Resolve exact Raft index of k2 write vs k3 write by splitting entries into two incrementals.
	split := len(entries) - 1 // k3 is last entry
	inc1, err := engine.CreateIncrementalBackup(
		ctx,
		"bk-inc-1",
		fullManifest.BackupID,
		fullManifest.BackupID,
		entries[:split],
		TransactionMetadata{PendingIntentsCount: 1},
		ts2,
		nil,
	)
	if err != nil {
		t.Fatalf("CreateIncrementalBackup 1: %v", err)
	}
	inc2, err := engine.CreateIncrementalBackup(
		ctx,
		"bk-inc-2",
		fullManifest.BackupID,
		inc1.BackupID,
		entries[split:],
		TransactionMetadata{PendingIntentsCount: 1},
		ts3,
		[]byte("coord-v2"),
	)
	if err != nil {
		t.Fatalf("CreateIncrementalBackup 2: %v", err)
	}

	// Validation-only dry run must verify full chain without keeping a directory.
	valRep, err := engine.RestoreToDir(ctx, RestoreOptions{
		BackupID: inc2.BackupID,
		Mode:     ModeValidationOnly,
	})
	if err != nil || !valRep.VerifiedOffline || valRep.Plan.ChainLength != 3 {
		t.Fatalf("ModeValidationOnly failed: rep=%+v err=%v", valRep, err)
	}

	// PITR by HLC strictly at ts2: k1 and k2 present, k_uncommitted hidden, k3 excluded!
	pitrHLCDir := filepath.Join(t.TempDir(), "restore-pitr-hlc")
	repHLC, err := engine.RestoreToDir(ctx, RestoreOptions{
		BackupID:           inc2.BackupID,
		Mode:               ModeSingleNode,
		TargetDir:          pitrHLCDir,
		OperatorConfirmed:  true,
		RewireToSingleNode: true,
		TargetHLC:          ts2,
	})
	if err != nil {
		t.Fatalf("RestoreToDir(PITR HLC): %v", err)
	}
	if repHLC.Plan.SkippedEntriesCount == 0 {
		t.Fatalf("expected PITR HLC at ts2 to skip k3 entry: %+v", repHLC.Plan)
	}

	rNode, rEng := startTestRaftNode(t, pitrHLCDir, 1)
	_ = rNode
	if got, ok := readKV(t, rEng, "k1"); !ok || got != "v1" {
		t.Fatalf("restored k1=%q ok=%v, want v1", got, ok)
	}
	if got, ok := readKV(t, rEng, "k2"); !ok || got != "v2" {
		t.Fatalf("restored k2=%q ok=%v, want v2", got, ok)
	}
	if got, ok := readKV(t, rEng, "k3"); ok {
		t.Fatalf("PITR HLC restored unexpected k3=%q past ts2", got)
	}
	if got, ok := readKV(t, rEng, "k_uncommitted"); ok {
		t.Fatalf("incomplete prepared 2PC write leaked into visible MVCC reads: %q", got)
	}

	// Verify coordinator WAL restored alongside node data.
	coordBytes, err := os.ReadFile(filepath.Join(pitrHLCDir, "coordinator.wal"))
	if err != nil || string(coordBytes) != "coord-v2" {
		t.Fatalf("restored coordinator.wal mismatch: data=%q err=%v", string(coordBytes), err)
	}

	// Invalid targets must fail cleanly.
	if _, err := engine.PlanRestore(ctx, RestoreOptions{BackupID: inc2.BackupID, TargetIndex: fullManifest.SnapshotIndex - 1}); !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("expected ErrInvalidTarget for pre-snapshot index, got %v", err)
	}
	if _, err := engine.PlanRestore(ctx, RestoreOptions{BackupID: inc2.BackupID, TargetIndex: inc2.WALEndIndex + 50}); !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("expected ErrInvalidTarget for future index, got %v", err)
	}
	if _, err := engine.PlanRestore(ctx, RestoreOptions{BackupID: inc2.BackupID, TargetHLC: hlc.Timestamp{Physical: 1, NodeID: 1}}); !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("expected ErrInvalidTarget for pre-snapshot HLC, got %v", err)
	}
}

func TestWALArchivalAndChainCorruptionDetection(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	node, eng := startTestRaftNode(t, srcDir, 1)
	commitKV(t, eng, "a", "1")
	bundle, err := BuildExportBundleFromNode("cluster-wal", "", "shard-a", node, eng, nil)
	if err != nil {
		t.Fatalf("BuildExportBundleFromNode: %v", err)
	}

	store, _ := NewLocalObjectStore(filepath.Join(t.TempDir(), "repo"))
	bk, _ := NewEngine(store, testKeyring(t, "key-v1"))
	full, err := bk.CreateFullBackup(ctx, "full-1", bundle)
	if err != nil {
		t.Fatalf("CreateFullBackup: %v", err)
	}

	commitKV(t, eng, "b", "2")
	commitKV(t, eng, "c", "3")
	entries, _, _ := node.CommittedEntriesAfter(full.WALEndIndex)
	if len(entries) < 2 {
		t.Fatalf("expected >= 2 WAL entries, got %d", len(entries))
	}

	// Missing first entry (gap) -> ErrChainBroken.
	if _, err := bk.CreateIncrementalBackup(ctx, "inc-gap", full.BackupID, full.BackupID, entries[1:], TransactionMetadata{}, hlc.Zero, nil); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("expected ErrChainBroken on missing WAL segment, got %v", err)
	}

	// Duplicate/overlapping entry -> ErrChainBroken.
	dupEntries := []raft.LogEntry{{Index: full.WALEndIndex, Term: 1, Type: raft.EntryNoOp}}
	if _, err := bk.CreateIncrementalBackup(ctx, "inc-dup", full.BackupID, full.BackupID, dupEntries, TransactionMetadata{}, hlc.Zero, nil); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("expected ErrChainBroken on overlapping WAL segment, got %v", err)
	}

	// Valid WAL archive segment.
	arch, err := bk.ArchiveWAL(ctx, "wal-arch-1", "cluster-wal", "shard-a", full.BackupID, full.BackupID, full.WALEndIndex+1, 1, entries)
	if err != nil {
		t.Fatalf("ArchiveWAL: %v", err)
	}
	// Out-of-order entries in ArchiveWAL rejected.
	badOrder := []raft.LogEntry{entries[1], entries[0]}
	if _, err := bk.ArchiveWAL(ctx, "wal-arch-bad", "cluster-wal", "shard-a", full.BackupID, full.BackupID, entries[0].Index, 2, badOrder); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("expected ErrChainBroken for out-of-order WAL entries, got %v", err)
	}

	// Corrupt stored archived WAL file -> checksum failure on VerifyBackup.
	objPath := filepath.Join(store.root, filepath.FromSlash(arch.Artifacts[0].ObjectKey))
	raw, _ := os.ReadFile(objPath)
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(objPath, raw, 0o600); err != nil {
		t.Fatalf("corrupt artifact: %v", err)
	}
	if _, err := bk.VerifyBackup(ctx, arch.BackupID); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch on corrupt WAL archive, got %v", err)
	}
}

func TestEncryptionKeyRotationZipBombAndTraversal(t *testing.T) {
	ctx := context.Background()
	store, _ := NewLocalObjectStore(filepath.Join(t.TempDir(), "repo"))
	krV1 := testKeyring(t, "key-v1")
	bkV1, _ := NewEngine(store, krV1)

	srcDir := filepath.Join(t.TempDir(), "src")
	node, eng := startTestRaftNode(t, srcDir, 1)
	commitKV(t, eng, "secret-key", "secret-val")
	bundle, err := BuildExportBundleFromNode("c-enc", "", "s1", node, eng, nil)
	if err != nil {
		t.Fatalf("BuildExportBundleFromNode: %v", err)
	}
	m1, err := bkV1.CreateFullBackup(ctx, "bk-rot-1", bundle)
	if err != nil {
		t.Fatalf("CreateFullBackup: %v", err)
	}

	// Rotate active key to key-v2 while preserving key-v1 in keyring: old backup still decrypts!
	krV2 := testKeyring(t, "key-v2")
	bkV2, _ := NewEngine(store, krV2)
	if _, err := bkV2.VerifyBackup(ctx, m1.BackupID); err != nil {
		t.Fatalf("key rotation broke decryption of older key-v1 backup: %v", err)
	}

	// Wrong key must fail authentication cleanly.
	wrongKP, _ := NewStaticKeyringProvider("key-v1", map[string][]byte{"key-v1": bytes.Repeat([]byte{0x99}, AES256KeyBytes)})
	bkWrong, _ := NewEngine(store, wrongKP)
	if _, err := bkWrong.VerifyBackup(ctx, m1.BackupID); !errors.Is(err, ErrDecryptFailed) {
		t.Fatalf("expected ErrDecryptFailed with wrong key, got %v", err)
	}

	// Key separation rejects reusing admin/client secret as backup key.
	if err := ValidateKeySeparation(bytes.Repeat([]byte{0x11}, AES256KeyBytes), string(bytes.Repeat([]byte{0x11}, AES256KeyBytes))); !errors.Is(err, ErrKeySeparation) {
		t.Fatalf("expected ErrKeySeparation, got %v", err)
	}

	// Bounded decompression rejects oversized compressed streams (zip bomb protection).
	huge := bytes.Repeat([]byte("A"), 256*1024)
	gzHuge, err := CompressPayload(CompressionGzip, huge)
	if err != nil {
		t.Fatalf("CompressPayload: %v", err)
	}
	if _, err := DecompressPayloadBounded(CompressionGzip, gzHuge, 64*1024); !errors.Is(err, ErrDecompressLimit) {
		t.Fatalf("expected ErrDecompressLimit, got %v", err)
	}

	// Object key traversal guards.
	for _, badKey := range []string{"", "../etc/passwd", "a/../../b", `a\b`, "a/\x00b", "/abs/path"} {
		if err := ValidateObjectKey(badKey); !errors.Is(err, ErrInvalidObjectKey) {
			t.Fatalf("expected ErrInvalidObjectKey for %q, got %v", badKey, err)
		}
	}
}

func TestS3CompatibleStoreMultipartRetryAndNoRedirects(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	objects := make(map[string][]byte)
	uploads := make(map[string]map[int][]byte)
	attempts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect-trap" || strings.Contains(r.URL.Path, "redir-target") {
			w.WriteHeader(http.StatusTemporaryRedirect)
			w.Header().Set("Location", "https://evil.example/steal")
			return
		}
		if r.URL.Path == "/s3bucket/redirect-me" {
			http.Redirect(w, r, "http://127.0.0.1:1/steal", http.StatusTemporaryRedirect)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/s3bucket/")
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			type obj struct {
				Key          string `xml:"Key"`
				Size         int64  `xml:"Size"`
				ETag         string `xml:"ETag"`
				LastModified string `xml:"LastModified"`
			}
			var res struct {
				XMLName  xml.Name `xml:"ListBucketResult"`
				Contents []obj    `xml:"Contents"`
			}
			mu.Lock()
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					res.Contents = append(res.Contents, obj{Key: k, Size: int64(len(v)), LastModified: time.Now().UTC().Format(time.RFC3339)})
				}
			}
			mu.Unlock()
			_ = xml.NewEncoder(w).Encode(res)
			return
		}

		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			mu.Lock()
			uploads["up-1"] = make(map[int][]byte)
			mu.Unlock()
			_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>`))
			return
		}
		if r.Method == http.MethodPut && r.URL.Query().Get("uploadId") == "up-1" {
			partNum := 0
			_, _ = fmt.Sscanf(r.URL.Query().Get("partNumber"), "%d", &partNum)
			body, _ := io.ReadAll(r.Body)
			sum := sha256.Sum256(body)
			mu.Lock()
			uploads["up-1"][partNum] = body
			mu.Unlock()
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:8])+`"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPost && r.URL.Query().Get("uploadId") == "up-1" {
			mu.Lock()
			var assembled []byte
			for i := 1; i <= len(uploads["up-1"]); i++ {
				assembled = append(assembled, uploads["up-1"][i]...)
			}
			objects[key] = assembled
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			attempts++
			failFirst := attempts == 1 && strings.Contains(key, "retry-test")
			if !failFirst {
				objects[key] = body
			}
			mu.Unlock()
			if failFirst {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set("X-Amz-Meta-Sha256", hex.EncodeToString(sum[:]))
			_, _ = w.Write(data)
		case http.MethodHead:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			mu.Lock()
			delete(objects, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	s3, err := NewS3CompatibleStore(S3Config{
		Endpoint:           srv.URL,
		Bucket:             "s3bucket",
		MultipartThreshold: 1024,
		PartSize:           1024,
		MaxRetries:         2,
	})
	if err != nil {
		t.Fatalf("NewS3CompatibleStore: %v", err)
	}

	// Single PUT with retry on transient 503.
	if _, err := s3.Put(ctx, "retry-test/obj.bin", []byte("hello-s3"), nil); err != nil {
		t.Fatalf("S3 Put retry failed: %v", err)
	}
	got, _, err := s3.Get(ctx, "retry-test/obj.bin")
	if err != nil || string(got) != "hello-s3" {
		t.Fatalf("S3 Get mismatch: got=%q err=%v", string(got), err)
	}

	// Multipart upload (> MultipartThreshold = 1024).
	big := bytes.Repeat([]byte("M"), 2500)
	if _, err := s3.Put(ctx, "big/blob.bin", big, nil); err != nil {
		t.Fatalf("S3 Multipart Put failed: %v", err)
	}
	gotBig, _, err := s3.Get(ctx, "big/blob.bin")
	if err != nil || !bytes.Equal(gotBig, big) {
		t.Fatalf("S3 Multipart roundtrip mismatch: len=%d err=%v", len(gotBig), err)
	}

	// Redirect refusal check.
	if _, _, err := s3.Get(ctx, "redirect-me"); err == nil {
		t.Fatalf("expected error on S3 HTTP redirect, got nil")
	}

	// Invalid endpoint scheme rejected.
	if _, err := NewS3CompatibleStore(S3Config{Endpoint: "ftp://bad.example", Bucket: "b"}); err == nil {
		t.Fatalf("expected invalid scheme S3 endpoint to be rejected")
	}
}

func TestRestoreSafetyRefusesOverwriteAndSupportsShardedCluster(t *testing.T) {
	ctx := context.Background()
	store, _ := NewLocalObjectStore(filepath.Join(t.TempDir(), "repo"))
	bk, _ := NewEngine(store, testKeyring(t, "key-v1"))

	// Two shards + coordinator WAL.
	nA, engA := startTestRaftNode(t, filepath.Join(t.TempDir(), "sA"), 1)
	nB, engB := startTestRaftNode(t, filepath.Join(t.TempDir(), "sB"), 1)
	commitKV(t, engA, "acct:A", "100")
	commitKV(t, engB, "acct:B", "200")

	// Also simulate a committed 2PC prepare+commit on both shards.
	if ok, _, err := engA.PrepareTxn(ctx, 501, []mvcc.WriteOp{{Key: "x", Value: []byte("yes")}}); err != nil || !ok {
		t.Fatalf("PrepareTxn A: ok=%v err=%v", ok, err)
	}
	if _, err := engA.CommitPreparedTxn(ctx, 501); err != nil {
		t.Fatalf("CommitPreparedTxn A: %v", err)
	}

	bA, _ := BuildExportBundleFromNode("sharded-c1", "org-1", "shard-a", nA, engA, nil)
	bB, _ := BuildExportBundleFromNode("sharded-c1", "org-1", "shard-b", nB, engB, nil)
	if _, err := bk.CreateFullBackup(ctx, "bk-sa", bA); err != nil {
		t.Fatalf("CreateFullBackup A: %v", err)
	}
	if _, err := bk.CreateFullBackup(ctx, "bk-sb", bB); err != nil {
		t.Fatalf("CreateFullBackup B: %v", err)
	}

	// Missing shard fails honestly!
	if _, err := bk.CreateShardedClusterBackup(ctx, "bk-cluster-incomplete", "sharded-c1", "org-1", []string{"shard-a", "shard-b"}, map[string]string{"shard-a": "bk-sa"}, nil); !errors.Is(err, ErrIncompleteBackup) {
		t.Fatalf("expected ErrIncompleteBackup for missing shard, got %v", err)
	}

	clusterMan, err := bk.CreateShardedClusterBackup(ctx, "bk-cluster-ok", "sharded-c1", "org-1", []string{"shard-a", "shard-b"}, map[string]string{
		"shard-a": "bk-sa",
		"shard-b": "bk-sb",
	}, []byte("2pc-log-record"))
	if err != nil {
		t.Fatalf("CreateShardedClusterBackup: %v", err)
	}
	if !clusterMan.TransactionMeta.CoordinatorLogIncluded || len(clusterMan.ShardManifests) != 2 {
		t.Fatalf("unexpected sharded cluster manifest: %+v", clusterMan)
	}

	// Refuse overwriting non-empty directory.
	nonEmpty := filepath.Join(t.TempDir(), "existing-prod")
	if err := os.MkdirAll(nonEmpty, 0o750); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(nonEmpty, "keep.txt"), []byte("do-not-clobber"), 0o600)
	if _, err := bk.RestoreToDir(ctx, RestoreOptions{
		BackupID:          "bk-sa",
		Mode:              ModeSingleNode,
		TargetDir:         nonEmpty,
		OperatorConfirmed: true,
	}); !errors.Is(err, ErrDestinationNotEmpty) {
		t.Fatalf("expected ErrDestinationNotEmpty, got %v", err)
	}

	// Refuse restore without OperatorConfirmed.
	if _, err := bk.RestoreToDir(ctx, RestoreOptions{
		BackupID:  "bk-sa",
		Mode:      ModeSingleNode,
		TargetDir: filepath.Join(t.TempDir(), "fresh"),
	}); err == nil {
		t.Fatalf("expected error without OperatorConfirmed")
	}

	// Full sharded restore into fresh isolated targets.
	dstA := filepath.Join(t.TempDir(), "restored-a")
	dstB := filepath.Join(t.TempDir(), "restored-b")
	dstCoord := filepath.Join(t.TempDir(), "restored-coord")
	reps, err := bk.RestoreShardedCluster(ctx, "bk-cluster-ok", map[string]ShardRestoreTarget{
		"shard-a": {ShardID: "shard-a", TargetDir: dstA, NodeID: 1, NodeAddr: "127.0.0.1:0"},
		"shard-b": {ShardID: "shard-b", TargetDir: dstB, NodeID: 1, NodeAddr: "127.0.0.1:0"},
	}, dstCoord, true, true)
	if err != nil || len(reps) != 2 {
		t.Fatalf("RestoreShardedCluster failed: reps=%+v err=%v", reps, err)
	}

	_, rEngA := startTestRaftNode(t, dstA, 1)
	_, rEngB := startTestRaftNode(t, dstB, 1)
	if got, ok := readKV(t, rEngA, "acct:A"); !ok || got != "100" {
		t.Fatalf("shard-a acct:A=%q ok=%v", got, ok)
	}
	if got, ok := readKV(t, rEngA, "x"); !ok || got != "yes" {
		t.Fatalf("shard-a 2PC committed key x=%q ok=%v", got, ok)
	}
	if got, ok := readKV(t, rEngB, "acct:B"); !ok || got != "200" {
		t.Fatalf("shard-b acct:B=%q ok=%v", got, ok)
	}
	if b, err := os.ReadFile(filepath.Join(dstCoord, "coordinator.wal")); err != nil || string(b) != "2pc-log-record" {
		t.Fatalf("restored coordinator wal mismatch: %q %v", string(b), err)
	}
}
