package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

func runControlPlaneCommand(ctx context.Context, cmd string, args []string) {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	cpURL := fs.String("cp-url", envOrDefaultCLI("KVCTL_CP_URL", "http://127.0.0.1:8095"), "Control Plane base URL (env KVCTL_CP_URL)")
	apiKey := fs.String("api-key", os.Getenv("KVCTL_API_KEY"), "Control Plane X-API-Key (env KVCTL_API_KEY)")
	bearer := fs.String("token", os.Getenv("KVCTL_TOKEN"), "Control Plane Bearer JWT (env KVCTL_TOKEN)")
	orgID := fs.String("org", os.Getenv("KVCTL_ORG_ID"), "Organization ID (env KVCTL_ORG_ID)")
	clusterID := fs.String("cluster", "", "Cluster ID")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON output")
	yesFlag := fs.Bool("yes", false, "Explicit confirmation for state-changing/destructive workflows")
	action := fs.String("action", "list", "Sub-action: list|check|plan|run|pause|resume|rollback|verify")
	targetVersion := fs.String("target-version", "", "Target version for upgrade commands")
	planID := fs.String("plan-id", "", "Upgrade or DR plan ID")
	deploymentID := fs.String("deployment-id", "", "Infrastructure deployment ID")
	opType := fs.String("op", "inspect", "Infrastructure operation type")
	_ = fs.Parse(args)

	if strings.TrimSpace(*orgID) == "" {
		log.Fatalf("%s requires -org (or KVCTL_ORG_ID)", cmd)
	}
	base := strings.TrimRight(strings.TrimSpace(*cpURL), "/") + "/api/v2/orgs/" + *orgID

	var method, endpoint string
	var body any
	switch cmd {
	case "infra":
		switch *action {
		case "providers", "list":
			method, endpoint = http.MethodGet, base+"/infra/providers"
		case "deployments":
			method, endpoint = http.MethodGet, base+"/infra/deployments"
		case "operations":
			method, endpoint = http.MethodGet, base+"/infra/operations"
		case "run":
			if *deploymentID == "" {
				log.Fatalf("infra -action run requires -deployment-id")
			}
			if (*opType == "stop" || *opType == "decommission" || *opType == "rollback") && !*yesFlag {
				log.Fatalf("WARNING: destructive infra operation %q requires -yes confirmation", *opType)
			}
			method = http.MethodPost
			endpoint = fmt.Sprintf("%s/infra/deployments/%s/operations", base, *deploymentID)
			body = map[string]any{"operation_type": *opType, "confirm": *yesFlag}
		default:
			log.Fatalf("unknown infra action %q", *action)
		}
	case "upgrade":
		switch *action {
		case "list", "status":
			if *clusterID == "" {
				log.Fatalf("upgrade status requires -cluster")
			}
			method, endpoint = http.MethodGet, base+"/clusters/"+*clusterID+"/upgrades"
		case "plan":
			if *clusterID == "" || *targetVersion == "" {
				log.Fatalf("upgrade -action plan requires -cluster and -target-version")
			}
			method, endpoint = http.MethodPost, base+"/clusters/"+*clusterID+"/upgrades"
			body = map[string]any{"target_version": *targetVersion}
		case "step", "pause", "resume", "rollback", "cancel":
			if *planID == "" {
				log.Fatalf("upgrade -action %s requires -plan-id", *action)
			}
			if (*action == "rollback" || *action == "cancel") && !*yesFlag {
				log.Fatalf("WARNING: upgrade %s requires -yes confirmation", *action)
			}
			method, endpoint = http.MethodPost, base+"/upgrades/"+*planID+"/action"
			body = map[string]any{"action": *action, "confirm": *yesFlag}
		default:
			log.Fatalf("unknown upgrade action %q", *action)
		}
	case "autoscale":
		if *clusterID == "" {
			log.Fatalf("autoscale requires -cluster")
		}
		if *action == "evaluate" {
			method, endpoint = http.MethodPost, base+"/clusters/"+*clusterID+"/autoscaling/evaluate"
			body = map[string]any{"component": "dataplane_node"}
		} else {
			method, endpoint = http.MethodGet, base+"/clusters/"+*clusterID+"/autoscaling"
		}
	case "placement":
		if *clusterID == "" {
			log.Fatalf("placement requires -cluster")
		}
		if *action == "plan" {
			method, endpoint = http.MethodPost, base+"/clusters/"+*clusterID+"/placement/plan"
			body = map[string]any{}
		} else {
			method, endpoint = http.MethodGet, base+"/clusters/"+*clusterID+"/placement"
		}
	case "dr":
		switch *action {
		case "verify":
			if *planID == "" {
				log.Fatalf("dr -action verify requires -plan-id")
			}
			method, endpoint = http.MethodPost, base+"/infra/dr-plans/"+*planID+"/verify"
			body = map[string]any{}
		default:
			method, endpoint = http.MethodGet, base+"/infra/dr-plans"
		}
	}

	var reqBody io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		reqBody = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reqBody)
	if err != nil {
		log.Fatalf("%s request error: %v", cmd, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if *apiKey != "" {
		req.Header.Set("X-API-Key", *apiKey)
	} else if *bearer != "" {
		req.Header.Set("Authorization", "Bearer "+*bearer)
	}

	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		log.Fatalf("%s request failed: %v", cmd, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 300 {
		log.Fatalf("%s failed (HTTP %d): %s", cmd, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if *jsonOut {
		fmt.Println(string(raw))
		return
	}
	var pretty any
	if json.Unmarshal(raw, &pretty) == nil {
		out, _ := json.MarshalIndent(pretty, "", "  ")
		fmt.Println(string(out))
		return
	}
	fmt.Println(string(raw))
}

func envOrDefaultCLI(k, d string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return d
}
