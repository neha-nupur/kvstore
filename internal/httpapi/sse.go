package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
)

// sseHub is a minimal Server-Sent-Events broadcaster. SSE was chosen over
// WebSocket deliberately (see PLAN.md §6.1): the dashboard only ever needs
// server->browser push, EventSource in the browser handles reconnection
// automatically, and a correct SSE server needs nothing beyond net/http —
// no handshake/framing protocol to implement by hand.
type sseHub struct {
	mu   sync.Mutex
	subs map[chan sseEvent]struct{}
}

type sseEvent struct {
	name    string
	payload []byte
}

func newSSEHub() *sseHub {
	return &sseHub{subs: make(map[chan sseEvent]struct{})}
}

// Broadcast fans a named event out to every currently-connected subscriber.
// Marshaling failures are dropped (logged nowhere — this is best-effort
// telemetry, not a durable log) rather than panicking the tick loop.
func (h *sseHub) Broadcast(name string, v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		return
	}
	ev := sseEvent{name: name, payload: payload}

	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- ev:
		default:
			// Subscriber's buffer is full (a slow/stuck browser tab) —
			// drop this tick's event for them rather than blocking the
			// broadcaster and stalling every other subscriber.
		}
	}
}

// CloseAll disconnects every subscriber, used on server shutdown.
func (h *sseHub) CloseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		close(ch)
		delete(h.subs, ch)
	}
}

func (h *sseHub) subscribe() chan sseEvent {
	ch := make(chan sseEvent, 32)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *sseHub) unsubscribe(ch chan sseEvent) {
	h.mu.Lock()
	if _, ok := h.subs[ch]; ok {
		delete(h.subs, ch)
		close(ch)
	}
	h.mu.Unlock()
}

func (h *sseHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // disable proxy buffering (nginx etc.)
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch := h.subscribe()
	defer h.unsubscribe(ch)

	// A small hello event lets the client (and tests) confirm the stream
	// is live without waiting for the first real tick.
	fmt.Fprintf(w, "event: connected\ndata: {}\n\n")
	flusher.Flush()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.name, ev.payload)
			flusher.Flush()
		}
	}
}
