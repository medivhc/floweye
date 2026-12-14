package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/medivhc/floweye/internal/config"
	"github.com/medivhc/floweye/internal/telemetry"
)

func newTestServer(t *testing.T, token string) (*Server, *telemetry.Service) {
	t.Helper()
	tel, err := telemetry.Init(t.TempDir(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tel.Close() })
	return New(config.Config{Version: "test", Mode: "all", Token: token}, tel), tel
}

func TestHealthMetricsVersion(t *testing.T) {
	s, _ := newTestServer(t, "")
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var h map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	for _, key := range []string{"ok", "status", "uptime", "version"} {
		if _, ok := h[key]; !ok {
			t.Fatalf("healthz missing %q: %v", key, h)
		}
	}
	resp, _ = http.Get(ts.URL + "/metrics")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "floweye_up 1") || !strings.Contains(string(body), "floweye_trace_events_total") {
		t.Fatalf("metrics: %s", body)
	}
}

func TestTraceIngestAndTail(t *testing.T) {
	s, _ := newTestServer(t, "")
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	line := `{"v":1,"ts":"2026-12-14T00:00:00Z","level":"info","event":"skeleton.test","kv":{"k":"v"}}`
	resp, err := http.Post(ts.URL+"/v1/trace", "application/x-ndjson", strings.NewReader(line+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	var accepted map[string]int
	_ = json.NewDecoder(resp.Body).Decode(&accepted)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || accepted["accepted"] != 1 {
		t.Fatalf("ingest status=%d body=%v", resp.StatusCode, accepted)
	}
	resp, _ = http.Get(ts.URL + "/v1/trace/tail?limit=5")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "skeleton.test") {
		t.Fatalf("tail: %s", body)
	}
}

func TestTraceRequiresToken(t *testing.T) {
	s, _ := newTestServer(t, "secret")
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/trace", strings.NewReader("not-json\n"))
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	req2, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/trace", strings.NewReader("not-json\n"))
	req2.Header.Set("Authorization", "Bearer secret")
	resp2, err2 := http.DefaultClient.Do(req2)
	if err2 != nil {
		t.Fatal(err2)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("authorized status = %d", resp2.StatusCode)
	}
}
