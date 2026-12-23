package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/client"
	"kvstore/internal/controlplane/dataplane"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl [-addrs host:port,...] <command> [args]")
	fmt.Fprintln(os.Stderr, "commands:")
	fmt.Fprintln(os.Stderr, "  get <key>")
	fmt.Fprintln(os.Stderr, "  put <key> <value>")
	fmt.Fprintln(os.Stderr, "  del <key>")
	fmt.Fprintln(os.Stderr, "  status <host:port>")
	fmt.Fprintln(os.Stderr, "  backup <export|verify> [flags]")
	fmt.Fprintln(os.Stderr, "  restore [flags]")
	fmt.Fprintln(os.Stderr, "  snapshot [flags]")
	fmt.Fprintln(os.Stderr, "  infra | upgrade | autoscale | placement | dr [flags]")
	os.Exit(2)
}

func resolveCLIKeyProvider(keyHex string) (backup.KeyProvider, error) {
	if strings.TrimSpace(keyHex) == "" {
		return nil, fmt.Errorf("-key-hex (64 hex chars / 32-byte AES-256 key) is required")
	}
	raw, err := hex.DecodeString(strings.TrimSpace(keyHex))
	if err != nil || len(raw) != backup.AES256KeyBytes {
		return nil, fmt.Errorf("-key-hex must decode to 32 bytes")
	}
	return backup.NewStaticKeyringProvider("cli-v1", map[string][]byte{"cli-v1": raw})
}

func main() {
	addrsFlag := flag.String("addrs", "127.0.0.1:9000", "comma separated list of known cluster addresses")
	timeoutFlag := flag.Duration("timeout", 10*time.Second, "overall command timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		usage()
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeoutFlag)
	defer cancel()

	switch args[0] {
	case "get":
		if len(args) != 2 {
			usage()
		}
		c := client.New(strings.Split(*addrsFlag, ","))
		val, found, err := c.Get(ctx, args[1])
		if err != nil {
			log.Fatalf("get failed: %v", err)
		}
		if !found {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(string(val))

	case "put":
		if len(args) != 3 {
			usage()
		}
		c := client.New(strings.Split(*addrsFlag, ","))
		if err := c.Put(ctx, args[1], []byte(args[2])); err != nil {
			log.Fatalf("put failed: %v", err)
		}
		fmt.Println("OK")

	case "del":
		if len(args) != 2 {
			usage()
		}
		c := client.New(strings.Split(*addrsFlag, ","))
		if err := c.Delete(ctx, args[1]); err != nil {
			log.Fatalf("delete failed: %v", err)
		}
		fmt.Println("OK")

	case "status":
		if len(args) != 2 {
			usage()
		}
		c := client.New(strings.Split(*addrsFlag, ","))
		text, err := c.Status(ctx, args[1])
		if err != nil {
			log.Fatalf("status failed: %v", err)
		}
		fmt.Println(text)

	case "snapshot":
		fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
		endpoint := fs.String("http-endpoint", "", "kvnode HTTP(S) admin endpoint (e.g. https://127.0.0.1:8081)")
		adminSecret := fs.String("admin-secret", os.Getenv("KVNODE_ADMIN_SECRET"), "HMAC admin secret")
		_ = fs.Parse(args[1:])
		if *endpoint == "" {
			log.Fatalf("snapshot requires -http-endpoint")
		}
		dc := dataplane.NewClient(dataplane.ClientOptions{
			Timeout:     *timeoutFlag,
			AdminSecret: *adminSecret,
			Policy:      dataplane.NetworkPolicy{AllowLoopback: true},
		})
		res, err := dc.TriggerSnapshot(ctx, *endpoint, fmt.Sprintf("cli-%d", time.Now().UnixNano()))
		if err != nil {
			log.Fatalf("snapshot failed: %v", err)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)

	case "backup":
		if len(args) < 2 {
			usage()
		}
		sub := args[1]
		switch sub {
		case "export":
			fs := flag.NewFlagSet("backup export", flag.ExitOnError)
			endpoint := fs.String("http-endpoint", "", "kvnode HTTP(S) admin endpoint")
			adminSecret := fs.String("admin-secret", os.Getenv("KVNODE_ADMIN_SECRET"), "HMAC admin secret")
			repoDir := fs.String("repo", "", "local backup repository directory")
			backupID := fs.String("backup-id", fmt.Sprintf("bk-%d", time.Now().UTC().UnixNano()), "backup ID")
			clusterID := fs.String("cluster-id", "standalone", "cluster ID")
			shardID := fs.String("shard-id", "", "optional shard ID")
			keyHex := fs.String("key-hex", os.Getenv("KVBACKUP_KEY_HEX"), "64-hex-char AES-256 backup key")
			_ = fs.Parse(args[2:])
			if *endpoint == "" || *repoDir == "" {
				log.Fatalf("backup export requires -http-endpoint and -repo")
			}
			kp, err := resolveCLIKeyProvider(*keyHex)
			if err != nil {
				log.Fatalf("backup export: %v", err)
			}
			store, err := backup.NewLocalObjectStore(*repoDir)
			if err != nil {
				log.Fatalf("backup export store: %v", err)
			}
			eng, err := backup.NewEngine(store, kp)
			if err != nil {
				log.Fatalf("backup export engine: %v", err)
			}
			dc := dataplane.NewClient(dataplane.ClientOptions{
				Timeout:     *timeoutFlag,
				AdminSecret: *adminSecret,
				Policy:      dataplane.NetworkPolicy{AllowLoopback: true},
			})
			bundle, err := dc.ExportBackupState(ctx, *endpoint, "cli-export", *clusterID, "", *shardID)
			if err != nil {
				log.Fatalf("backup export fetch failed: %v", err)
			}
			m, err := eng.CreateFullBackup(ctx, *backupID, bundle)
			if err != nil {
				log.Fatalf("backup export write failed: %v", err)
			}
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(m)

		case "verify":
			fs := flag.NewFlagSet("backup verify", flag.ExitOnError)
			repoDir := fs.String("repo", "", "local backup repository directory")
			backupID := fs.String("backup-id", "", "backup ID to verify")
			keyHex := fs.String("key-hex", os.Getenv("KVBACKUP_KEY_HEX"), "64-hex-char AES-256 backup key")
			_ = fs.Parse(args[2:])
			if *repoDir == "" || *backupID == "" {
				log.Fatalf("backup verify requires -repo and -backup-id")
			}
			kp, err := resolveCLIKeyProvider(*keyHex)
			if err != nil {
				log.Fatalf("backup verify: %v", err)
			}
			store, err := backup.NewLocalObjectStore(*repoDir)
			if err != nil {
				log.Fatalf("backup verify store: %v", err)
			}
			eng, err := backup.NewEngine(store, kp)
			if err != nil {
				log.Fatalf("backup verify engine: %v", err)
			}
			chain, err := eng.VerifyBackupChain(ctx, *backupID)
			if err != nil {
				log.Fatalf("backup verification failed: %v", err)
			}
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(map[string]any{"verified": true, "chain_length": len(chain), "leaf": chain[len(chain)-1]})

		default:
			usage()
		}

	case "restore":
		fs := flag.NewFlagSet("restore", flag.ExitOnError)
		repoDir := fs.String("repo", "", "local backup repository directory")
		backupID := fs.String("backup-id", "", "backup ID to restore")
		targetDir := fs.String("target-dir", "", "empty or new destination directory")
		targetIdx := fs.Uint64("target-index", 0, "optional Raft index PITR target")
		nodeID := fs.Uint64("node-id", 1, "restored node ID")
		singleNode := fs.Bool("single-node", true, "rewire restored node to isolated single-node configuration")
		confirm := fs.Bool("confirm", false, "explicit operator confirmation to write restore target")
		validateOnly := fs.Bool("validate-only", false, "dry-run decrypt + replay validation without writing target")
		keyHex := fs.String("key-hex", os.Getenv("KVBACKUP_KEY_HEX"), "64-hex-char AES-256 backup key")
		_ = fs.Parse(args[1:])
		if *repoDir == "" || *backupID == "" {
			log.Fatalf("restore requires -repo and -backup-id")
		}
		kp, err := resolveCLIKeyProvider(*keyHex)
		if err != nil {
			log.Fatalf("restore: %v", err)
		}
		store, err := backup.NewLocalObjectStore(*repoDir)
		if err != nil {
			log.Fatalf("restore store: %v", err)
		}
		eng, err := backup.NewEngine(store, kp)
		if err != nil {
			log.Fatalf("restore engine: %v", err)
		}
		mode := backup.ModeSingleNode
		if *validateOnly {
			mode = backup.ModeValidationOnly
		}
		rep, err := eng.RestoreToDir(ctx, backup.RestoreOptions{
			BackupID:           *backupID,
			Mode:               mode,
			TargetDir:          *targetDir,
			OperatorConfirmed:  *confirm,
			NewNodeID:          *nodeID,
			RewireToSingleNode: *singleNode,
			TargetIndex:        *targetIdx,
		})
		if err != nil {
			log.Fatalf("restore failed: %v", err)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)

	case "infra", "upgrade", "autoscale", "placement", "dr":
		runControlPlaneCommand(ctx, args[0], args[1:])

	default:
		usage()
	}
}
