package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/rakunlabs/kafka-console/internal/config"
	"github.com/rakunlabs/kafka-console/internal/kafka"
)

func newTestServer(t *testing.T, cfg *config.Config) http.Handler {
	t.Helper()

	registry, err := kafka.NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(registry.Close)

	ui := fstest.MapFS{
		"index.html":             {Data: []byte("<!doctype html><title>kafka-console</title>")},
		"assets/app-AbCd1234.js": {Data: []byte("console.log(1)")},
	}

	server, err := newServer(cfg, registry, ui)
	if err != nil {
		t.Fatal(err)
	}

	return server
}

func serve(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))

	return w
}

func TestSecurityHeaders(t *testing.T) {
	for _, base := range []string{"", "/console"} {
		h := newTestServer(t, &config.Config{
			Server:   config.Server{BasePath: base},
			Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}}},
		})

		if base != "" {
			if w := serve(t, h, http.MethodGet, base); w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != base+"/" {
				t.Errorf("%s: %d to %q, want a redirect to %s/", base, w.Code, w.Header().Get("Location"), base)
			}
		}

		for path, status := range map[string]int{
			base + "/":                            http.StatusOK,
			base + "/topics/orders":               http.StatusOK, // SPA route
			base + "/assets/app-AbCd1234.js":      http.StatusOK,
			base + "/api/v1/info":                 http.StatusOK,
			base + "/api/v1/nope":                 http.StatusNotFound,
			base + "/api/v1/clusters/nope/topics": http.StatusNotFound,
		} {
			w := serve(t, h, http.MethodGet, path)
			if w.Code != status {
				t.Errorf("%s: status %d, want %d", path, w.Code, status)
			}

			for name, want := range map[string]string{
				"X-Frame-Options":         "SAMEORIGIN",
				"Content-Security-Policy": "frame-ancestors 'self'",
				"X-Content-Type-Options":  "nosniff",
			} {
				if got := w.Header().Get(name); got != want {
					t.Errorf("%s: %s = %q, want %q", path, name, got, want)
				}
			}
		}
	}
}

func TestJSONNotFound(t *testing.T) {
	off := false
	h := newTestServer(t, &config.Config{
		Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}, Features: config.Features{Security: &off}}},
	})

	// An unknown API path and a switched-off feature answer the same JSON.
	for _, path := range []string{"/api/v1/nope", "/api/v1/clusters/local/acls"} {
		w := serve(t, h, http.MethodGet, path)

		var body map[string]string
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusNotFound || body["message"] != "not found" {
			t.Errorf("%s: %d %q", path, w.Code, w.Body.String())
		}

		if ct := w.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("%s: content type %q", path, ct)
		}
	}
}

func TestWriteJSONErrorEscapes(t *testing.T) {
	w := httptest.NewRecorder()
	writeJSONError(w, http.StatusBadRequest, `say "hi"`)

	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["message"] != `say "hi"` {
		t.Fatalf("%q: %v", w.Body.String(), err)
	}
}

// The UI reads features by their config keys.
func TestFeaturesJSON(t *testing.T) {
	off := false
	h := newTestServer(t, &config.Config{
		Features: config.Features{DeleteTopic: &off},
		Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}, Features: config.Features{Security: &off}}},
	})

	var info struct {
		Features map[string]bool `json:"features"`
	}
	if err := json.Unmarshal(serve(t, h, http.MethodGet, "/api/v1/info").Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}

	want := map[string]bool{
		"security": true, "create_topic": true, "delete_topic": false, "alter_topic": true,
		"delete_records": true, "delete_group": true, "alter_broker": true,
	}
	if len(info.Features) != len(want) {
		t.Fatalf("features %v, want %v", info.Features, want)
	}
	for k, v := range want {
		if info.Features[k] != v {
			t.Errorf("global %s = %v, want %v", k, info.Features[k], v)
		}
	}

	var clusters []clusterInfo
	if err := json.Unmarshal(serve(t, h, http.MethodGet, "/api/v1/clusters").Body.Bytes(), &clusters); err != nil {
		t.Fatal(err)
	}

	if f := clusters[0].Features; f["security"] || f["delete_topic"] || !f["create_topic"] {
		t.Errorf("cluster features %v", f)
	}
}

// A page on an allowed origin can call the API from a browser: the
// preflight passes and writes are not refused as cross-site. Other origins
// get neither, and without server.cors no origin is allowed.
func TestAPICORS(t *testing.T) {
	cfg := func(cors config.CORS) *config.Config {
		return &config.Config{
			Server:   config.Server{BasePath: "/console", CORS: cors},
			Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}}},
		}
	}

	request := func(h http.Handler, method, origin string, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), method, "/console/api/v1/clusters/nope/topics/t/messages", nil)
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "cross-site")
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	preflight := map[string]string{"Access-Control-Request-Method": http.MethodPost, "Access-Control-Request-Headers": "content-type,x-api-key"}

	h := newTestServer(t, cfg(config.CORS{AllowOrigins: []string{"https://*.example.com"}, AllowHeaders: []string{"x-api-key"}}))

	w := request(h, http.MethodOptions, "https://ops.example.com", preflight)
	if w.Header().Get("Access-Control-Allow-Origin") != "https://ops.example.com" {
		t.Fatalf("allowed preflight: %d %v", w.Code, w.Header())
	}

	// The cluster is unknown, so getting past the origin check is a 404.
	if w := request(h, http.MethodPost, "https://ops.example.com", nil); w.Code != http.StatusNotFound || w.Header().Get("Access-Control-Allow-Origin") == "" {
		t.Fatalf("allowed write: %d %s %v", w.Code, w.Body.String(), w.Header())
	}

	if w := request(h, http.MethodOptions, "https://evil.example", preflight); w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("other origin preflight allowed: %v", w.Header())
	}

	if w := request(h, http.MethodPost, "https://evil.example", nil); w.Code != http.StatusForbidden {
		t.Fatalf("other origin write: %d", w.Code)
	}

	off := newTestServer(t, cfg(config.CORS{}))
	if w := request(off, http.MethodOptions, "https://ops.example.com", preflight); w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("no CORS configured, preflight allowed: %v", w.Header())
	}

	if w := request(off, http.MethodPost, "https://ops.example.com", nil); w.Code != http.StatusForbidden {
		t.Fatalf("no CORS configured, write: %d", w.Code)
	}
}

// The Swagger UI and its spec are served under the base path, with the
// spec's base path pointing at the API there.
func TestAPIDocs(t *testing.T) {
	h := newTestServer(t, &config.Config{
		Server:   config.Server{BasePath: "/console"},
		Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}}},
	})

	if w := serve(t, h, http.MethodGet, "/console/api/docs"); w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != "/console/api/docs/" {
		t.Fatalf("docs root: %d %q", w.Code, w.Header().Get("Location"))
	}

	if w := serve(t, h, http.MethodGet, "/console/api/docs/index.html"); w.Code != http.StatusOK {
		t.Fatalf("index: %d", w.Code)
	}

	w := serve(t, h, http.MethodGet, "/console/api/docs/doc.json")

	var spec struct {
		BasePath string                     `json:"basePath"`
		Paths    map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &spec); err != nil || w.Code != http.StatusOK {
		t.Fatalf("spec: %d %v", w.Code, err)
	}

	if spec.BasePath != "/console/api/v1" {
		t.Errorf("basePath %q", spec.BasePath)
	}

	if _, ok := spec.Paths["/clusters/{cluster}/topics/{topic}/count"]; !ok {
		t.Errorf("count endpoint missing from the spec")
	}
}

// Kafka allows a slash in group IDs, schema subjects, SCRAM users and the
// console's own cluster names. The UI escapes it as %2F; each such request
// must reach its handler with the whole name, not 404 as two segments.
func TestNamesWithSlashReachTheirHandler(t *testing.T) {
	h := newTestServer(t, &config.Config{
		Clusters: map[string]*config.Cluster{"local": {Brokers: []string{"localhost:1"}}, "team/a": {Brokers: []string{"localhost:1"}}},
	})

	for _, tc := range []struct {
		method, path string
		want         int
	}{
		// No broker or registry answers here, so reaching the handler is a
		// 502 or a 501, while a route that did not match would be a 404.
		{http.MethodGet, "/api/v1/clusters/local/groups/team%2Fa", http.StatusBadGateway},
		{http.MethodGet, "/api/v1/clusters/local/topics/orders/count?group=team%2Fa", http.StatusBadGateway},
		{http.MethodGet, "/api/v1/clusters/local/schemas/subjects/team%2Fa", http.StatusNotImplemented},
		{http.MethodGet, "/api/v1/clusters/team%2Fa/topics", http.StatusBadGateway},
	} {
		w := serve(t, h, tc.method, tc.path)
		if w.Code != tc.want {
			t.Errorf("%s %s: %d, want %d: %s", tc.method, tc.path, w.Code, tc.want, w.Body.String())
		}
	}
}
