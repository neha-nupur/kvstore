package httpapi

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

// withMiddleware wraps a handler with panic recovery (so one broken
// request can never take the whole node down) and per-route request
// metrics, so the HTTP layer itself feeds the same anomaly detector the
// raft/storage layer does.
func (s *Server) withMiddleware(route string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("httpapi: panic in route %q: %v", route, rec)
				s.cfg.Metrics.Counter("http_panics_total").Inc()
				writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("internal error: %v", rec))
			}
		}()

		stop := s.cfg.Metrics.Histogram("http_" + route + "_latency_ms").StartTimer()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		h(sw, r)
		stop()

		s.cfg.Metrics.Counter("http_" + route + "_total").Inc()
		if sw.status >= 400 {
			s.cfg.Metrics.Counter("http_" + route + "_errors_total").Inc()
		}
	}
}

// statusWriter captures the status code a handler wrote, since
// http.ResponseWriter doesn't expose it after the fact.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
