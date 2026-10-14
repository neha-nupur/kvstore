package httpapi

import (
	"embed"
	"net/http"
)

//go:embed webui/index.html
var webUIFiles embed.FS

// registerWebUI serves the single-file dashboard at both "/" and
// "/dashboard". The dashboard is entirely self-contained (inline CSS/JS,
// no CDN dependency), consistent with the rest of this project's
// zero-third-party-dependency principle.
//
// This intentionally does NOT use http.FileServer: net/http's file server
// has a special case that 301-redirects any request path ending in
// "/index.html" to the same path with that suffix stripped — which, for a
// handler that rewrites "/" to "/index.html" internally, produces an
// infinite redirect loop back to "/". Serving the embedded bytes directly
// sidesteps that entirely and is simpler for a single-file asset anyway.
func (s *Server) registerWebUI() {
	data, err := webUIFiles.ReadFile("webui/index.html")
	if err != nil {
		// Embedding failure is a build-time programming error (a missing
		// file), never a runtime condition — panic here is caught
		// immediately by any test or manual run, not by production
		// traffic.
		panic("httpapi: embedding dashboard assets: " + err.Error())
	}

	serve := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}

	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		serve(w, r)
	})
	s.mux.HandleFunc("/dashboard", serve)
}
