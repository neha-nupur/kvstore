package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/transport"
)

const kvOpTimeout = 5 * time.Second

func isFencedWriteErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "range fenced")
}

// isMaxBytesError reports whether err came from an http.MaxBytesReader
// tripping its cap (the wrapped error type differs across Go versions, so
// match on the documented message rather than the concrete type).
func isMaxBytesError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "request body too large")
}

// handleKV serves GET/PUT/DELETE on /api/v1/kv/{key}. The key is
// everything after the prefix, URL-path-unescaped by net/http already;
// keys containing '/' are supported since we don't further split on it.
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/kv/")
	if key == "" {
		writeJSONError(w, http.StatusBadRequest, "missing key in path /api/v1/kv/{key}")
		return
	}
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key is %d bytes, cap is %d", len(key), maxKeyBytes))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), kvOpTimeout)
	defer cancel()

	switch r.Method {
	case http.MethodGet:
		val, found, err := s.cfg.KV.Get(ctx, key)
		if err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key": key, "value": string(val), "found": found,
		})

	case http.MethodPut:
		var body struct {
			Value string `json:"value"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxKVBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			if isMaxBytesError(err) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
				return
			}
			writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if len(body.Value) > maxValueBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("value is %d bytes, cap is %d", len(body.Value), maxValueBytes))
			return
		}
		if err := s.cfg.KV.Put(ctx, key, []byte(body.Value)); err != nil {
			if isFencedWriteErr(err) {
				writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "code": "shard_fenced"})
				return
			}
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})

	case http.MethodDelete:
		if err := s.cfg.KV.Delete(ctx, key); err != nil {
			if isFencedWriteErr(err) {
				writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "code": "shard_fenced"})
				return
			}
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})

	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed on /api/v1/kv/{key}")
	}
}

type txnOpJSON struct {
	Kind  string `json:"kind"` // "put" | "delete"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

func (s *Server) handleTxn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "txn requires POST")
		return
	}
	var body struct {
		Ops []txnOpJSON `json:"ops"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxTxnBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		if isMaxBytesError(err) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if len(body.Ops) == 0 {
		writeJSONError(w, http.StatusBadRequest, "txn requires at least one op")
		return
	}
	if len(body.Ops) > maxTxnOps {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("txn has %d ops, cap is %d", len(body.Ops), maxTxnOps))
		return
	}

	ops := make([]transport.KVOp, 0, len(body.Ops))
	for _, op := range body.Ops {
		switch op.Kind {
		case "put":
			if len(op.Key) > maxKeyBytes {
				writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("txn op key is %d bytes, cap is %d", len(op.Key), maxKeyBytes))
				return
			}
			if len(op.Value) > maxValueBytes {
				writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("txn op value is %d bytes, cap is %d", len(op.Value), maxValueBytes))
				return
			}
			ops = append(ops, transport.KVOp{Kind: transport.OpPut, Key: op.Key, Value: []byte(op.Value)})
		case "delete":
			ops = append(ops, transport.KVOp{Kind: transport.OpDelete, Key: op.Key})
		default:
			writeJSONError(w, http.StatusBadRequest, "unknown txn op kind: "+op.Kind+" (want \"put\" or \"delete\")")
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), kvOpTimeout)
	defer cancel()
	if err := s.cfg.KV.Txn(ctx, ops); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleKeys serves GET /api/v1/keys?prefix=&limit=, browsing THIS NODE's
// local MVCC state directly (not routed through the leader-seeking
// client). This is intentionally not a linearizable read — it's for
// dashboard browsing/debugging, and the response says so.
func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSONError(w, http.StatusMethodNotAllowed, "keys requires GET")
		return
	}
	prefix := r.URL.Query().Get("prefix")
	limit := clampLimit(r.URL.Query().Get("limit"), 100)

	kvs := s.cfg.Engine.Store().ScanLatest(prefix, limit)
	out := make([]map[string]string, len(kvs))
	for i, kv := range kvs {
		out[i] = map[string]string{"key": kv.Key, "value": string(kv.Value)}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"keys":   out,
		"note":   "reflects this node's local state, not a linearizable cluster-wide read",
		"prefix": prefix,
		"limit":  limit,
		"count":  len(out),
	})
}
