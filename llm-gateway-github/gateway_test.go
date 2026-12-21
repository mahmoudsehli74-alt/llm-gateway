package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func waitFor(t *testing.T, d time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", d)
}

// newMockUpstream returns a server that:
//   - GET /models  -> two free models "test-model" and "test-model-2"
//   - POST /chat/completions -> 429 (with Retry-After + rate-limit headers
//     and a JSON error body) the first time key "k1" is used for chat,
//     then 200 with a JSON echo plus rate-limit headers.
func newMockUpstream(t *testing.T) *httptest.Server {
	t.Helper()
	var k1Seen atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/models":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{{"id": "test-model"}, {"id": "test-model-2"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/chat/completions":
			auth := r.Header.Get("Authorization")
			w.Header().Set("x-ratelimit-limit-requests", "100")
			w.Header().Set("x-ratelimit-limit-tokens", "8000")
			if strings.Contains(auth, "k1") && !k1Seen.Swap(true) {
				w.Header().Set("x-ratelimit-remaining-requests", "0")
				w.Header().Set("Retry-After", "3")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"error":{"message":"rate limit reached"}}`)
				return
			}
			w.Header().Set("x-ratelimit-remaining-requests", "99")
			w.Header().Set("x-ratelimit-remaining-tokens", "5000")
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": body["model"], "ok": true, "key": auth,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// statusPayload mirrors the /v1/status response for assertions.
type statusPayload struct {
	Status         string `json:"status"`
	Summary        string `json:"summary"`
	FreeModels     int    `json:"free_models_count"`
	Totals         totals `json:"totals"`
	Providers      []struct {
		Name         string   `json:"name"`
		Status       string   `json:"status"`
		Discovery    string   `json:"last_discovery"`
		ManualModels []string `json:"manual_models"`
		Totals       totals   `json:"totals"`
		Keys         []struct {
			KeyPrefix         string `json:"key_prefix"`
			Healthy           bool   `json:"healthy"`
			CooldownRemaining int64  `json:"cooldown_remaining_sec"`
			Error             string `json:"error"`
			Requests          int64  `json:"requests"`
			RequestsToday     int64  `json:"requests_today"`
			Successes         int64  `json:"successes"`
			Errors            int64  `json:"errors"`
			Quota             *struct {
				RemainingRequests *int `json:"remaining_requests"`
				LimitRequests     *int `json:"limit_requests"`
				RemainingTokens   *int `json:"remaining_tokens"`
				LimitTokens       *int `json:"limit_tokens"`
			} `json:"quota"`
		} `json:"keys"`
	} `json:"providers"`
	Ranked []struct {
		ID       string  `json:"id"`
		Provider string  `json:"provider"`
		Score    float64 `json:"score"`
	} `json:"ranked_free_models"`
}

type totals struct {
	Requests          int64 `json:"requests"`
	RequestsToday     int64 `json:"requests_today"`
	Successes         int64 `json:"successes"`
	Errors            int64 `json:"errors"`
	RemainingRequests *int  `json:"remaining_requests"`
}

func doStatus(t *testing.T, g *Gateway) statusPayload {
	t.Helper()
	rec := httptest.NewRecorder()
	g.HandleStatus(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status: HTTP %d", rec.Code)
	}
	var p statusPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("status decode: %v\n%s", err, rec.Body.String())
	}
	return p
}

func postConfigReq(t *testing.T, g *Gateway, body any) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/config", bytes.NewReader(mustJSON(t, body)))
	req.Header.Set("Content-Type", "application/json")
	g.HandleConfig(rec, req)
	return rec
}

func chatReq(t *testing.T, g *Gateway, model string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"`+model+`"}`))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	g.HandleChatCompletions(rec, req)
	return rec
}

func TestGatewayFlow(t *testing.T) {
	upstream := newMockUpstream(t)

	cfg := &Config{ListenAddr: "127.0.0.1:0"}
	cfg.Providers = []ProviderConfig{{
		Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k1", "k2"}, CooldownSec: 60,
	}}
	if err := cfg.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	g := NewGateway(cfg, "")
	g.DiscoverAll()
	if got := len(g.registry.Ranked()); got != 2 {
		t.Fatalf("expected 2 discovered models, got %d", got)
	}

	// /v1/chat/completions with "test-model": round-robin hands out k2
	// (k1 was used by discovery), so this succeeds directly.
	rec := chatReq(t, g, "test-model", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("chat: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	if out["ok"] != true {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}

	// Next request rotates to k1: the mock 429s it (Retry-After 3), the
	// gateway must cool it down and transparently fail over to k2.
	recAuto := chatReq(t, g, "auto", nil)
	if recAuto.Code != http.StatusOK {
		t.Fatalf("auto after k1 429: expected 200, got %d: %s", recAuto.Code, recAuto.Body.String())
	}

	// k1 must be cooling down with a friendly reason, a live countdown,
	// and a 0-remaining quota observation.
	st := doStatus(t, g)
	if st.Status != "degraded" {
		t.Fatalf("expected degraded status, got %q (summary %q)", st.Status, st.Summary)
	}
	if !strings.Contains(st.Summary, "429 Rate Limit") {
		t.Fatalf("summary should contain the friendly reason: %q", st.Summary)
	}
	if strings.Contains(st.Summary, "rate limit reached") && !strings.Contains(st.Summary, "429") {
		t.Fatalf("summary should lead with the status code: %q", st.Summary)
	}
	if len(st.Providers) != 1 || len(st.Providers[0].Keys) != 2 {
		t.Fatalf("expected 1 provider / 2 keys, got %+v", st.Providers)
	}
	prov := st.Providers[0]
	if prov.Status != "degraded" {
		t.Fatalf("provider status: got %q want degraded", prov.Status)
	}
	k1, k2 := prov.Keys[0], prov.Keys[1]
	if k1.Healthy {
		t.Fatalf("k1 should be in cooldown: %+v", k1)
	}
	if k1.CooldownRemaining < 1 || k1.CooldownRemaining > 3 {
		t.Fatalf("k1 countdown should be 1..3s (Retry-After), got %d", k1.CooldownRemaining)
	}
	if !strings.Contains(k1.Error, "429 Rate Limit") || !strings.Contains(k1.Error, "rate limit reached") {
		t.Fatalf("k1 error should be friendly + upstream message: %q", k1.Error)
	}
	if k1.Quota == nil || k1.Quota.RemainingRequests == nil || *k1.Quota.RemainingRequests != 0 {
		t.Fatalf("k1 quota should show 0 remaining: %+v", k1.Quota)
	}
	if !k2.Healthy {
		t.Fatalf("k2 should be healthy: %+v", k2)
	}
	if k2.Quota == nil || k2.Quota.RemainingRequests == nil || *k2.Quota.RemainingRequests != 99 {
		t.Fatalf("k2 quota should show 99 remaining: %+v", k2.Quota)
	}
	if k2.Quota.LimitRequests == nil || *k2.Quota.LimitRequests != 100 {
		t.Fatalf("k2 quota limit should be 100: %+v", k2.Quota)
	}
	if k2.Quota.RemainingTokens == nil || *k2.Quota.RemainingTokens != 5000 {
		t.Fatalf("k2 token quota should be 5000: %+v", k2.Quota)
	}
	if k1.RequestsToday < 1 || k2.RequestsToday < 1 {
		t.Fatalf("requests_today must be tracked: k1=%d k2=%d", k1.RequestsToday, k2.RequestsToday)
	}
	// Aggregated totals = sum of per-key counters.
	var sumToday, sumReq, sumOK, sumErr int64
	var sumRemain int
	known := false
	for _, k := range prov.Keys {
		sumToday += k.RequestsToday
		sumReq += k.Requests
		sumOK += k.Successes
		sumErr += k.Errors
		if k.Quota != nil && k.Quota.RemainingRequests != nil {
			sumRemain += *k.Quota.RemainingRequests
			known = true
		}
	}
	if st.Totals.RequestsToday != sumToday || st.Totals.Requests != sumReq ||
		st.Totals.Successes != sumOK || st.Totals.Errors != sumErr {
		t.Fatalf("global totals %+v != sum of keys (%d/%d/%d/%d)",
			st.Totals, sumToday, sumReq, sumOK, sumErr)
	}
	if known {
		if st.Totals.RemainingRequests == nil || *st.Totals.RemainingRequests != sumRemain {
			t.Fatalf("global remaining %v != %d", st.Totals.RemainingRequests, sumRemain)
		}
	}
	if prov.Totals.RequestsToday != sumToday {
		t.Fatalf("provider totals %d != %d", prov.Totals.RequestsToday, sumToday)
	}

	// /v1/models must include "auto" plus the discovered models.
	rec3 := httptest.NewRecorder()
	g.HandleModels(rec3, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	for _, want := range []string{`"id":"auto"`, `"id":"test-model"`, `"id":"test-model-2"`} {
		if !strings.Contains(rec3.Body.String(), want) {
			t.Fatalf("models missing %s: %s", want, rec3.Body.String())
		}
	}
}

// TestStatusNoServerMetrics guarantees /v1/status exposes only
// human-facing data: no RAM, no uptime, no low-level metrics.
func TestStatusNoServerMetrics(t *testing.T) {
	upstream := newMockUpstream(t)
	cfg := &Config{ListenAddr: "127.0.0.1:0"}
	cfg.Providers = []ProviderConfig{{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k"}}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	g := NewGateway(cfg, "")
	g.DiscoverAll()

	rec := httptest.NewRecorder()
	g.HandleStatus(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
	body := rec.Body.String()
	for _, banned := range []string{"memory_alloc_mb", "memory_sys_mb", "uptime_sec", "memory", "goroutines"} {
		if strings.Contains(body, banned) {
			t.Fatalf("status must not expose %q: %s", banned, body)
		}
	}
	var p statusPayload
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if p.Status != "ok" {
		t.Fatalf("expected ok, got %q (%q)", p.Status, p.Summary)
	}
	if p.Summary != "All Systems Operational" {
		t.Fatalf("summary: %q", p.Summary)
	}
	if p.FreeModels != 2 {
		t.Fatalf("free models: %d", p.FreeModels)
	}
	if len(p.Ranked) != 2 || p.Ranked[0].Score < p.Ranked[1].Score {
		t.Fatalf("ranked models wrong: %+v", p.Ranked)
	}
	if len(p.Providers) != 1 || p.Providers[0].Status != "healthy" {
		t.Fatalf("provider: %+v", p.Providers)
	}
	if p.Providers[0].Discovery != "ok" {
		t.Fatalf("discovery status: %q", p.Providers[0].Discovery)
	}
}

// TestManualModels verifies manually added model IDs join the active pool
// and ranking, including a keyless provider with only manual models.
func TestManualModels(t *testing.T) {
	upstream := newMockUpstream(t)
	cfg := &Config{ListenAddr: "127.0.0.1:0"}
	cfg.Providers = []ProviderConfig{
		{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k"}, ManualModels: []string{"manual-alpha"}},
		// "hand" models endpoint 404s: only manual models can join.
		{Name: "hand", BaseURL: upstream.URL, ModelsEndpoint: "/v4/models",
			ManualModels: []string{"manual-beta", "manual-beta", " "}},
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	// validate() dedupes and drops blank manual entries.
	if got := len(cfg.Providers[1].ManualModels); got != 1 {
		t.Fatalf("manual models should be deduped to 1, got %d (%v)", got, cfg.Providers[1].ManualModels)
	}

	g := NewGateway(cfg, "")
	g.DiscoverAll()

	byProv := map[string][]string{}
	for _, m := range g.registry.Ranked() {
		byProv[m.Provider] = append(byProv[m.Provider], m.ID)
	}
	if got := strings.Join(byProv["mock"], ","); !strings.Contains(got, "manual-alpha") ||
		!strings.Contains(got, "test-model") {
		t.Fatalf("mock models should include discovered + manual: %s", got)
	}
	if got := strings.Join(byProv["hand"], ","); got != "manual-beta" {
		t.Fatalf("hand models: %s", got)
	}

	// /v1/models lists manual models too.
	rec := httptest.NewRecorder()
	g.HandleModels(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if !strings.Contains(rec.Body.String(), `"id":"manual-beta"`) {
		t.Fatalf("models missing manual-beta: %s", rec.Body.String())
	}

	// Chat with the manual model on the keyless provider.
	rec2 := chatReq(t, g, "manual-beta", nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("manual chat: expected 200, got %d: %s", rec2.Code, rec2.Body.String())
	}

	// Status shows the manual provider with a neutral badge.
	st := doStatus(t, g)
	for _, p := range st.Providers {
		if p.Name == "hand" {
			if p.Status != "manual" {
				t.Fatalf("hand status: %q want manual", p.Status)
			}
			if len(p.ManualModels) != 1 || p.ManualModels[0] != "manual-beta" {
				t.Fatalf("hand manual models: %v", p.ManualModels)
			}
			if len(p.Keys) != 0 {
				t.Fatalf("hand should have no keys: %+v", p.Keys)
			}
		}
	}
}

// TestConfigManagement covers: adding a provider through POST /v1/config
// (which must auto-discover), ranking persistence, and the discover
// endpoint's provider filter + wait mode.
func TestConfigManagement(t *testing.T) {
	upstream := newMockUpstream(t)
	tf := t.TempDir() + "/config.json"
	initial := &Config{
		ListenAddr: "127.0.0.1:0",
		Providers:  []ProviderConfig{{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k"}}},
	}
	if err := initial.validate(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tf, mustJSON(t, initial), 0o640); err != nil {
		t.Fatal(err)
	}
	g := NewGateway(initial, tf)
	g.DiscoverAll()

	// 1) Add a second provider via the API.
	added := &Config{
		ListenAddr: "127.0.0.1:0",
		Providers: []ProviderConfig{
			{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k"}},
			{Name: "mock2", BaseURL: upstream.URL, APIKeys: []string{"k2"}},
		},
	}
	rec := postConfigReq(t, g, added)
	if rec.Code != http.StatusOK {
		t.Fatalf("post config: %d %s", rec.Code, rec.Body.String())
	}
	// Saved to disk?
	raw, err := os.ReadFile(tf)
	if err != nil || !strings.Contains(string(raw), `"mock2"`) {
		t.Fatalf("config.json not persisted: %v %s", err, raw)
	}
	// Reload must auto-discover the new provider without further action.
	waitFor(t, 3*time.Second, func() bool {
		for _, m := range g.registry.Ranked() {
			if m.Provider == "mock2" {
				return true
			}
		}
		return false
	})

	// GET returns what was saved.
	recGet := httptest.NewRecorder()
	g.HandleConfig(recGet, httptest.NewRequest(http.MethodGet, "/v1/config", nil))
	var got Config
	if err := json.Unmarshal(recGet.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Providers) != 2 {
		t.Fatalf("providers: %d", len(got.Providers))
	}

	// 2) Reorder ranking; must persist and drive the ranked list.
	reordered := &Config{
		ListenAddr:      "127.0.0.1:0",
		PriorityModels:  []string{"test-model", "test-model-2"},
		Providers:       added.Providers,
	}
	rec2 := postConfigReq(t, g, reordered)
	if rec2.Code != http.StatusOK {
		t.Fatalf("post reorder: %d %s", rec2.Code, rec2.Body.String())
	}
	recGet2 := httptest.NewRecorder()
	g.HandleConfig(recGet2, httptest.NewRequest(http.MethodGet, "/v1/config", nil))
	var got2 Config
	if err := json.Unmarshal(recGet2.Body.Bytes(), &got2); err != nil {
		t.Fatal(err)
	}
	if len(got2.PriorityModels) != 2 || got2.PriorityModels[0] != "test-model" ||
		got2.PriorityModels[1] != "test-model-2" {
		t.Fatalf("priority_models not persisted: %v", got2.PriorityModels)
	}
	g.DiscoverAll() // make ranking deterministic
	ranked := g.registry.Ranked()
	if len(ranked) < 4 {
		t.Fatalf("expected >=4 ranked entries (2 providers x 2 models), got %d", len(ranked))
	}
	// heuristic favours test-model-2; the user's order must win.
	if ranked[0].ID != "test-model" {
		t.Fatalf("ranked[0] = %q, want test-model (priority override)", ranked[0].ID)
	}
	if ranked[len(ranked)-1].ID != "test-model-2" {
		t.Fatalf("ranked[last] = %q, want test-model-2", ranked[len(ranked)-1].ID)
	}

	// 3) Discover endpoint: provider filter + synchronous wait.
	recD := httptest.NewRecorder()
	reqD := httptest.NewRequest(http.MethodPost, "/v1/discover",
		strings.NewReader(`{"provider":"mock","wait":true}`))
	reqD.Header.Set("Content-Type", "application/json")
	g.HandleDiscover(recD, reqD)
	if recD.Code != http.StatusOK {
		t.Fatalf("discover wait: %d %s", recD.Code, recD.Body.String())
	}
	var dj map[string]any
	_ = json.Unmarshal(recD.Body.Bytes(), &dj)
	if dj["status"] != "done" {
		t.Fatalf("discover wait status: %v", dj)
	}
	health, _ := dj["health"].(map[string]any)
	if health["mock"] != "ok" {
		t.Fatalf("health[mock] = %v", health["mock"])
	}

	// Unknown provider -> 400.
	recU := httptest.NewRecorder()
	reqU := httptest.NewRequest(http.MethodPost, "/v1/discover",
		strings.NewReader(`{"provider":"nope"}`))
	reqU.Header.Set("Content-Type", "application/json")
	g.HandleDiscover(recU, reqU)
	if recU.Code != http.StatusBadRequest {
		t.Fatalf("unknown provider: want 400, got %d", recU.Code)
	}

	// Empty body -> fire and forget.
	recE := httptest.NewRecorder()
	g.HandleDiscover(recE, httptest.NewRequest(http.MethodPost, "/v1/discover", nil))
	if recE.Code != http.StatusOK || !strings.Contains(recE.Body.String(), "triggered") {
		t.Fatalf("discover async: %d %s", recE.Code, recE.Body.String())
	}
}

// TestClientKeysIgnored proves any client credential (including the
// documented sk-gateway-local dummy) is accepted — the gateway is
// unauthenticated and localhost-bound.
func TestClientKeysIgnored(t *testing.T) {
	upstream := newMockUpstream(t)
	cfg := &Config{ListenAddr: "127.0.0.1:0"}
	cfg.Providers = []ProviderConfig{{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k"}}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	g := NewGateway(cfg, "")
	g.DiscoverAll()

	cases := map[string]map[string]string{
		"dummy key":  {"Authorization": "Bearer sk-gateway-local"},
		"x-api-key":  {"x-api-key": "sk-gateway-local"},
		"random key": {"Authorization": "Bearer whatever-else"},
		"no key":     {},
	}
	for name, hdr := range cases {
		rec := chatReq(t, g, "test-model", hdr)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d: %s", name, rec.Code, rec.Body.String())
		}
	}
}

// TestUIContent checks the embedded page ships the required UX and is
// free of technical clutter.
func TestUIContent(t *testing.T) {
	html := string(uiHTML)
	required := []string{
		"Unified Base URL", "Unified API Key", "Auto Model ID",
		"sk-gateway-local", "location.origin",
		"All Systems Operational", "Add Provider", "Fetch Free Models",
		"Manual models", "Model Ranking", "Copy",
		"Google AI Studio", "OpenRouter", "Groq", "DeepSeek",
	}
	for _, m := range required {
		if !strings.Contains(html, m) {
			t.Errorf("ui.html missing required marker %q", m)
		}
	}
	banned := []string{
		"memory_alloc", "memory_sys", "uptime", "RAM", "rss",
		"sessionStorage", "proxy_secret_key", "Authorization",
	}
	for _, m := range banned {
		if strings.Contains(html, m) {
			t.Errorf("ui.html must not contain %q", m)
		}
	}
}

func TestRankerOrdering(t *testing.T) {
	priority := map[string]int{"gemini-2.5-pro": 0}
	cases := []struct {
		a, b string
		want bool // a should outrank b
	}{
		{"llama-3.3-70b-versatile", "llama-3.1-8b", true},
		{"gemini-2.5-flash", "gemini-2.0-flash", true},
		{"gemini-2.5-pro", "gemini-2.5-flash", true}, // priority override
		{"gpt-4o-mini", "gpt-4o", false},
	}
	for _, c := range cases {
		if got := ScoreModel(c.a, priority) > ScoreModel(c.b, priority); got != c.want {
			t.Errorf("ScoreModel(%q) > ScoreModel(%q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
	// A long priority list (100+ entries) must still beat heuristic scores.
	long := map[string]int{}
	for i := 0; i < 150; i++ {
		long["m-"+string(rune('a'+i%26))+string(rune('a'+i/26))] = i
	}
	last := "m-" + string(rune('a'+149%26)) + string(rune('a'+149/26))
	if ScoreModel(last, long) <= ScoreModel("gemini-2.5-flash", nil) {
		t.Fatalf("entry #150 of a priority list must still outrank heuristic scores")
	}
}

// TestLiveServerSmoke boots the real HTTP server over a loopback port and
// verifies /healthz responds.
func TestLiveServerSmoke(t *testing.T) {
	upstream := newMockUpstream(t)
	gw := NewGateway(&Config{
		ListenAddr: "127.0.0.1:18080",
		Providers:  []ProviderConfig{{Name: "m", BaseURL: upstream.URL, APIKeys: []string{"k"}}},
	}, "")
	if err := gw.Config().validate(); err != nil {
		t.Fatal(err)
	}
	go gw.DiscoveryLoop()
	srv := &http.Server{Addr: "127.0.0.1:18080", Handler: gw.mux()}
	go srv.ListenAndServe()
	defer srv.Close()
	time.Sleep(200 * time.Millisecond)
	resp, err := http.Get("http://127.0.0.1:18080/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz: %d", resp.StatusCode)
	}
}

func TestUIAndConfigEndpoints(t *testing.T) {
	upstream := newMockUpstream(t)
	cfg := &Config{ListenAddr: "127.0.0.1:0"}
	cfg.Providers = []ProviderConfig{{Name: "mock", BaseURL: upstream.URL, APIKeys: []string{"k1"}}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	tf := t.TempDir() + "/config.json"
	if b, err := json.Marshal(cfg); err == nil {
		_ = os.WriteFile(tf, b, 0o640)
	}
	g := NewGateway(cfg, tf)
	g.DiscoverAll()

	// /ui serves the embedded HTML without auth.
	recUI := httptest.NewRecorder()
	g.HandleUI(recUI, httptest.NewRequest(http.MethodGet, "/ui", nil))
	if recUI.Code != http.StatusOK || !strings.Contains(recUI.Body.String(), "</html>") {
		t.Fatalf("ui: expected HTML, got %d", recUI.Code)
	}

	// GET /v1/config returns the active config (no auth required).
	recC := httptest.NewRecorder()
	g.HandleConfig(recC, httptest.NewRequest(http.MethodGet, "/v1/config", nil))
	if recC.Code != http.StatusOK || !strings.Contains(recC.Body.String(), `"providers"`) {
		t.Fatalf("get config: %d %s", recC.Code, recC.Body.String())
	}

	// POST /v1/config with a modified config persists + reloads.
	edited := *cfg
	edited.Providers[0].APIKeys = []string{"k1", "k2"}
	recP := postConfigReq(t, g, &edited)
	if recP.Code != http.StatusOK {
		t.Fatalf("post config: %d %s", recP.Code, recP.Body.String())
	}
	if got := len(g.Pool("mock").Snapshot()); got != 2 {
		t.Fatalf("expected 2 keys after reload, got %d", got)
	}

	// Invalid config is rejected with 400.
	bad := edited
	bad.Providers = nil
	recB := postConfigReq(t, g, &bad)
	if recB.Code != http.StatusBadRequest {
		t.Fatalf("bad config: expected 400, got %d", recB.Code)
	}

	// POST /v1/discover triggers a discovery pass.
	recD := httptest.NewRecorder()
	g.HandleDiscover(recD, httptest.NewRequest(http.MethodPost, "/v1/discover", nil))
	if recD.Code != http.StatusOK {
		t.Fatalf("discover: %d %s", recD.Code, recD.Body.String())
	}

	// Config endpoints are served without authentication.
	recU := httptest.NewRecorder()
	g.HandleConfig(recU, httptest.NewRequest(http.MethodGet, "/v1/config", nil))
	if recU.Code != http.StatusOK {
		t.Fatalf("config without key: expected 200, got %d", recU.Code)
	}
}
