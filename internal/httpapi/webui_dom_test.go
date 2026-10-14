//go:build integration

// DOM-level tests for the dashboard's "Cluster ring" score table. The
// dashboard is a single embedded HTML file with inline JS; these tests
// execute that JS (verbatim, via goja) against a minimal DOM to prove
// scoreTable actually gets populated from recommendation data instead of
// showing the "enable -ai and -peer-http" placeholder forever.
//
// Regression context: applyRecommendation() received per-node fitness
// scores but only drew the ring and advisor box — the <table id="scoreTable">
// kept its static placeholder row no matter what, falsely implying a
// configuration problem on healthy clusters.

package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dop251/goja"
)

// dashboardScript extracts the single inline <script> block from the
// embedded dashboard HTML so tests run exactly the shipped JS.
func dashboardScript(t *testing.T) string {
	t.Helper()
	data, err := webUIFiles.ReadFile("webui/index.html")
	if err != nil {
		t.Fatalf("read embedded dashboard: %v", err)
	}
	s := string(data)
	start := strings.Index(s, "<script>")
	end := strings.Index(s, "</script>")
	if start < 0 || end < 0 || end <= start {
		t.Fatalf("dashboard has no inline <script> block to test")
	}
	return s[start+len("<script>") : end]
}

// scoreTableHarness builds a goja VM with a tiny permissive DOM: every
// getElementById auto-vivifies a dummy element (so the script's init and
// SSE wiring are harmless no-ops), except #scoreTable whose tbody is real
// and inspectable. fetch and EventSource are stubbed out.
func scoreTableHarness(t *testing.T) *goja.Runtime {
	t.Helper()
	vm := goja.New()
	dom := `(() => {
    class El {
      constructor(tag) {
        this.tagName = tag; this.children = []; this.className = '';
        this.__text = ''; this.id = '';
      }
      // innerHTML behaves like the real thing where these tests rely on
      // it: assigning clears the children (e.g. tbody.innerHTML = '').
      get innerHTML() { return this.__text; }
      set innerHTML(v) { this.children = []; this.__text = v; }
      appendChild(c) { this.children.push(c); return c; }
      setAttribute(k, v) { this[k] = v; }
      addEventListener() {}
      remove() {}
      get classList() { return { add() {}, remove() {}, toggle() {} }; }
      get textContent() {
        if (this.children.length === 0) return this.__text;
        return this.children.map(c => c.textContent).join('');
      }
      set textContent(v) { this.children = []; this.__text = v; }
      querySelectorAll(sel) {
        const out = [];
        const walk = el => {
          for (const c of el.children) {
            if (sel.endsWith('tr') && c.tagName === 'TR') out.push(c);
            walk(c);
          }
        };
        walk(this);
        return out;
      }
    }
    // Doc-level selector (e.g. clearing stale pulse circles): nothing
    // persistent exists outside #scoreTable in this harness.
    const docAll = () => [];
    const byId = new Map();
    const table = new El('TABLE'); table.id = 'scoreTable';
    const tbody = new El('TBODY');
    const placeholder = new El('TR');
    const ph = new El('TD'); ph.textContent = 'enable -ai and -peer-http for multi-node scoring';
    placeholder.appendChild(ph); tbody.appendChild(placeholder); table.appendChild(tbody);
    byId.set('scoreTable', table);
    const doc = {
      getElementById(id) {
        if (!byId.has(id)) byId.set(id, new El('DIV'));
        return byId.get(id);
      },
      querySelector(sel) { return sel === '#scoreTable tbody' ? tbody : new El('DIV'); },
      querySelectorAll(sel) { return docAll(sel); },
      createElement(tag) { return new El(tag.toUpperCase()); },
    };
    // Expose as real JS values (a Go-side Export round trip would strip
    // the class methods these tests call).
    globalThis.__tbody = tbody;
    globalThis.__doc = doc;
    return true;
  })()`
	if _, err := vm.RunString(dom); err != nil {
		t.Fatalf("DOM harness: %v", err)
	}
	vm.Set("document", vm.Get("__doc"))
	// Stub the browser surface the script's init path touches so running
	// the whole script is side-effect free for these tests.
	if _, err := vm.RunString(`
    window = { addEventListener() {} };
    fetch = () => Promise.resolve({ ok: true, json: async () => ({}) });
    EventSource = class { addEventListener() {} };
  `); err != nil {
		t.Fatalf("browser stubs: %v", err)
	}
	return vm
}

// runApplyRecommendation runs the shipped applyRecommendation against the
// given rec and returns the tbody's rows as text (one string per <tr>,
// cells joined by "|").
func runApplyRecommendation(t *testing.T, rec map[string]any) []string {
	t.Helper()
	vm := scoreTableHarness(t)
	if rec == nil {
		vm.RunString("var rec = undefined;")
	} else {
		vm.Set("rec", rec)
	}
	prog := dashboardScript(t) + `
;applyRecommendation(rec);
JSON.stringify(globalThis.__tbody.querySelectorAll('tbody tr').map(tr =>
  tr.children.map(td => td.textContent).filter(s => s !== '').join('|')));`
	v, err := vm.RunString(prog)
	if err != nil {
		t.Fatalf("run dashboard script: %v", err)
	}
	var rows []string
	if err := json.Unmarshal([]byte(v.String()), &rows); err != nil {
		t.Fatalf("decode rows: %v", err)
	}
	return rows
}

const placeholderText = "enable -ai and -peer-http for multi-node scoring"

func TestDashboardScoreTablePopulatedFromRecommendation(t *testing.T) {
	rec := map[string]any{
		"current_leader":  1,
		"should_transfer": false,
		"scores": []map[string]any{
			{"node_id": 3, "score": 0.91},
			{"node_id": 1, "score": 0.78},
			{"node_id": 2, "score": 0.55},
		},
	}
	rows := runApplyRecommendation(t, rec)
	if len(rows) != 3 {
		t.Fatalf("expected 3 score rows after a recommendation with scores, got %d: %v", len(rows), rows)
	}
	want := []string{
		"node 3|0.91",
		"node 1 (leader)|0.78",
		"node 2|0.55",
	}
	for i, w := range want {
		if rows[i] != w {
			t.Errorf("row %d = %q, want %q", i, rows[i], w)
		}
	}
}

func TestDashboardScoreTablePlaceholderWhenNoData(t *testing.T) {
	for name, rec := range map[string]map[string]any{
		"undefined rec": nil,
		"empty rec":     {},
	} {
		rows := runApplyRecommendation(t, rec)
		if len(rows) != 1 || !strings.Contains(rows[0], placeholderText) {
			t.Errorf("rec=%v: expected the placeholder row to remain, got %v", name, rows)
		}
	}
}

func TestDashboardScoreTableFallsBackWhenNoScores(t *testing.T) {
	rec := map[string]any{"current_leader": 1, "should_transfer": false, "scores": []any{}}
	rows := runApplyRecommendation(t, rec)
	if len(rows) != 1 || !strings.Contains(rows[0], placeholderText) {
		t.Fatalf("expected placeholder fallback when a recommendation carries no scores, got %v", rows)
	}
}
