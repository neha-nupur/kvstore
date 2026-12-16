package httpapi

import (
	"fmt"
	"net/http"
)

// handleHealth exposes a strictly minimal public health indicator suitable for
// load balancer readiness probes without leaking cluster membership or KV data.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSONError(w, http.StatusMethodNotAllowed, "health requires GET")
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	health := "ok"
	if !st.HasLeader {
		health = "degraded"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":     health,
		"node_id":    st.ID,
		"role":       st.Role.String(),
		"has_leader": st.HasLeader,
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSONError(w, http.StatusMethodNotAllowed, "status requires GET")
		return
	}
	writeJSON(w, http.StatusOK, s.adapter.localStatusJSON())
}

func (s *Server) handleMetricsProm(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprint(w, s.cfg.Metrics.RenderProm())
}

func (s *Server) handleMetricsJSON(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.cfg.Metrics.Snapshot())
}
