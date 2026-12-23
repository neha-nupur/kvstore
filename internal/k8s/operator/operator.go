// Package operator defines Kubernetes Custom Resource types (KVStoreCluster,
// KVStoreShard, KVStoreNode, KVStoreBackup, KVStoreRestore) and the Raft-aware
// reconciler foundation. Actual Data Plane Raft membership remains authoritative;
// the reconciler never strips voters below quorum or deletes PVCs on teardown.
package operator

import (
	"fmt"
	"time"
)

// KVStoreCluster represents the cluster CRD spec and observed status.
type KVStoreCluster struct {
	Name       string            `json:"name"`
	Namespace  string            `json:"namespace"`
	Generation int64             `json:"generation"`
	Spec       ClusterSpec       `json:"spec"`
	Status     ReconcileStatus   `json:"status"`
}

type ClusterSpec struct {
	Version            string `json:"version"`
	Replicas           int    `json:"replicas"`
	Shards             int    `json:"shards"`
	StorageSize        string `json:"storageSize"`
	MinAvailableQuorum int    `json:"minAvailableQuorum"`
	RetainPVCOnDelete  bool   `json:"retainPvcOnDelete"`
}

// KVStoreShard represents an individual shard Raft group CR.
type KVStoreShard struct {
	Name      string `json:"name"`
	Cluster   string `json:"cluster"`
	Voters    []int  `json:"voters"`
	Learners  []int  `json:"learners"`
	LeaderID  int    `json:"leaderId"`
}

// KVStoreNode represents a single Data Plane pod/PVC identity CR.
type KVStoreNode struct {
	Name       string `json:"name"`
	Shard      string `json:"shard"`
	RaftID     uint64 `json:"raftId"`
	Role       string `json:"role"` // leader | follower | learner
	Ready      bool   `json:"ready"`
	PVCBound   bool   `json:"pvcBound"`
}

// KVStoreBackup triggers/tracks consistent Data Plane snapshots in Kubernetes.
type KVStoreBackup struct {
	Name       string `json:"name"`
	Cluster    string `json:"cluster"`
	BackupType string `json:"backupType"`
	Verified   bool   `json:"verified"`
}

// KVStoreRestore orchestrates verified isolated restoration in Kubernetes.
type KVStoreRestore struct {
	Name      string `json:"name"`
	Cluster   string `json:"cluster"`
	BackupRef string `json:"backupRef"`
	Verified  bool   `json:"verified"`
}

type Condition struct {
	Type    string `json:"type"`
	Status  string `json:"status"` // True | False | Unknown
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type ReconcileStatus struct {
	ObservedGeneration int64       `json:"observedGeneration"`
	ReadyReplicas      int         `json:"readyReplicas"`
	AuthoritativeVoters int        `json:"authoritativeVoters"`
	QuorumHealthy      bool        `json:"quorumHealthy"`
	Conditions         []Condition `json:"conditions"`
	LastReconcileAt    time.Time   `json:"lastReconcileAt"`
}

// ReconcileAction describes a non-destructive action the operator should take.
type ReconcileAction struct {
	Kind   string `json:"kind"` // none | add_learner | promote_learner | transfer_leader_and_drain | wait_for_pdb
	Reason string `json:"reason"`
}

// ReconcileCluster computes the next Raft-safe reconciliation action without
// blindly forcing Data Plane membership or violating PodDisruptionBudgets.
func ReconcileCluster(cr *KVStoreCluster, observedVoters, observedHealthy int) (ReconcileAction, ReconcileStatus) {
	quorum := observedVoters/2 + 1
	if observedVoters == 0 {
		quorum = cr.Spec.Replicas/2 + 1
	}
	pdbMin := cr.Spec.MinAvailableQuorum
	if pdbMin < quorum {
		pdbMin = quorum
	}
	quorumHealthy := observedVoters == 0 || observedHealthy >= quorum

	st := ReconcileStatus{
		ObservedGeneration:  cr.Generation,
		ReadyReplicas:       observedHealthy,
		AuthoritativeVoters: observedVoters,
		QuorumHealthy:       quorumHealthy,
		LastReconcileAt:     time.Now().UTC(),
		Conditions: []Condition{
			{
				Type:    "QuorumHealthy",
				Status:  boolStr(quorumHealthy),
				Reason:  fmt.Sprintf("HealthyVoters_%d_of_%d", observedHealthy, observedVoters),
				Message: fmt.Sprintf("Need at least %d voters for Raft quorum", quorum),
			},
			{
				Type:    "PVCRetentionProtected",
				Status:  "True",
				Reason:  "SafeDecommission",
				Message: "StatefulSet PVCs are never deleted automatically during ordinary scale-down or decommission",
			},
		},
	}

	if observedVoters > 0 && observedHealthy < pdbMin {
		return ReconcileAction{
			Kind:   "wait_for_pdb",
			Reason: fmt.Sprintf("PodDisruptionBudget requires >= %d available voters (currently %d)", pdbMin, observedHealthy),
		}, st
	}
	if cr.Spec.Replicas > observedVoters && observedVoters > 0 {
		return ReconcileAction{
			Kind:   "add_learner",
			Reason: fmt.Sprintf("Desired replicas (%d) > authoritative Raft voters (%d); add pod as non-voting learner before promotion", cr.Spec.Replicas, observedVoters),
		}, st
	}
	if cr.Spec.Replicas < observedVoters {
		if observedHealthy-1 < quorum {
			return ReconcileAction{
				Kind:   "wait_for_pdb",
				Reason: "Cannot drain voter without compromising Raft quorum",
			}, st
		}
		return ReconcileAction{
			Kind:   "transfer_leader_and_drain",
			Reason: fmt.Sprintf("Desired replicas (%d) < authoritative Raft voters (%d); drain member via Data Plane admin API", cr.Spec.Replicas, observedVoters),
		}, st
	}
	return ReconcileAction{Kind: "none", Reason: "Desired replicas match authoritative Raft membership"}, st
}

func boolStr(v bool) string {
	if v {
		return "True"
	}
	return "False"
}
