package operator

import "testing"

func TestReconcileClusterQuorumAndPDBSafety(t *testing.T) {
	cr := &KVStoreCluster{
		Name:       "primary",
		Namespace:  "kvstore-system",
		Generation: 3,
		Spec: ClusterSpec{
			Version:            "1.0.0",
			Replicas:           2,
			MinAvailableQuorum: 2,
			RetainPVCOnDelete:  true,
		},
	}

	// Scaling down 3 -> 2 with only 2 healthy voters would breach quorum on drain (2-1 < 2)
	act, st := ReconcileCluster(cr, 3, 2)
	if act.Kind != "wait_for_pdb" || !st.QuorumHealthy {
		t.Fatalf("expected wait_for_pdb safety block, got action=%+v status=%+v", act, st)
	}

	// Scaling up 3 -> 5 must schedule add_learner first
	cr.Spec.Replicas = 5
	act, _ = ReconcileCluster(cr, 3, 3)
	if act.Kind != "add_learner" {
		t.Fatalf("expected add_learner scale-up action, got %s", act.Kind)
	}

	// Scaling down 3 -> 2 when all 3 voters are healthy permits leadership transfer + drain
	cr.Spec.Replicas = 2
	act, _ = ReconcileCluster(cr, 3, 3)
	if act.Kind != "transfer_leader_and_drain" {
		t.Fatalf("expected transfer_leader_and_drain action, got %s", act.Kind)
	}
}
