package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Gateway is the core of the service: routing, failover, and HTTP handlers.
type Gateway struct {
	mu          sync.RWMutex
	cfg         *Config
	configPath  string
	pools       map[string]*KeyPool
	registry    *Registry
	client      *http.Client
	startTime   time.Time

	firstDiscovery chan struct{}
	firstOnce      sync.Once
}

func NewGateway(cfg *Config, configPath string) *Gateway {
	g := &Gateway{
		cfg:            cfg,
		configPath:     configPath,
		pools:          make(map[string]*KeyPool),
		registry:       NewRegistry(),
		startTime:      time.Now(),
		firstDiscovery: make(chan struct{}),
	}
	g.buildPoolsLocked()
	g.client = &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:          20,
			MaxIdleConnsPerHost:   10,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
		},
	}
	return g
}

func (g *Gateway) buildPoolsLocked() {
	g.pools = make(map[string]*KeyPool, len(g.cfg.Providers))
	for i := range g.cfg.Providers {
		pc := &g.cfg.Providers[i]
		g.pools[pc.Name] = NewKeyPool(pc.APIKeys, pc.cooldown())
	}
}

// Config returns the active configuration. Configs are immutable after
// load; Reload swaps in a fresh one, so the pointer is safe to use.
func (g *Gateway) Config() *Config {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.cfg
}

func (g *Gateway) Pool(name string) *KeyPool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.pools[name]
}

func (g *Gateway) markFirstDiscovery() {
	g.firstOnce.Do(func() { close(g.firstDiscovery) })
}

// Reload re-reads the config file and swaps it in without dropping
// in-flight requests. Key cooldown state is preserved for surviving keys.
func (g *Gateway) Reload(path string) {
	cfg, err := LoadConfig(path)
	if err != nil {
		log.Printf("reload failed, keeping old config: %v", err)
		return
	}
	g.mu.Lock()
	oldPools := g.pools
	g.cfg = cfg
	g.buildPoolsLocked()
	for name, pool := range g.pools {
		pool.MergeFrom(oldPools[name])
	}
	g.mu.Unlock()
	log.Printf("config reloaded: %d providers, %d priority models", len(cfg.Providers), len(cfg.PriorityModels))
	go g.DiscoverAll()
}

// WatchConfig polls the config file's mtime and reloads on change.
func (g *Gateway) WatchConfig(path string) {
	var lastMod time.Time
	var lastSize int64
	if fi, err := os.Stat(path); err == nil {
		lastMod, lastSize = fi.ModTime(), fi.Size()
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		fi, err := os.Stat(path)
		if err != nil {
			continue
		}
		if fi.ModTime().After(lastMod) || fi.Size() != lastSize {
			lastMod, lastSize = fi.ModTime(), fi.Size()
			log.Printf("config file changed, reloading")
			g.Reload(path)
		}
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg, "type": "gateway_error"},
	})
}

func (g *Gateway) HandleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// mux returns the configured HTTP router. Exposed for tests and main.
//
// No endpoint requires authentication: the gateway is intended to bind to
// localhost (default 127.0.0.1:8080) and be reached only from a trusted
// network or behind an authenticated reverse proxy.
func (g *Gateway) mux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", g.HandleHealthz)
	mux.HandleFunc("/ui", g.HandleUI)
	mux.HandleFunc("/ui/", g.HandleUI)
	mux.HandleFunc("/v1/chat/completions", g.HandleChatCompletions)
	mux.HandleFunc("/v1/models", g.HandleModels)
	mux.HandleFunc("/v1/status", g.HandleStatus)
	mux.HandleFunc("/v1/config", g.HandleConfig)
	mux.HandleFunc("/v1/discover", g.HandleDiscover)
	return mux
}

// candidate is one (provider, model) pair the gateway may try.
type candidate struct {
	provider string
	model    string
}

func (g *Gateway) HandleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	cfg := g.Config()
	body, err := io.ReadAll(io.LimitReader(r.Body, cfg.maxBody()))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if req.Model == "" {
		writeError(w, http.StatusBadRequest, "model is required")
		return
	}

	// If discovery hasn't finished yet, give "auto" a brief chance to
	// populate the registry instead of failing immediately.
	if isAutoModel(req.Model) && len(g.registry.Ranked()) == 0 {
		select {
		case <-g.firstDiscovery:
		case <-time.After(15 * time.Second):
		}
	}

	candidates := g.routeCandidates(req.Model)
	if len(candidates) == 0 {
		writeError(w, http.StatusNotFound, fmt.Sprintf("no route for model %q (discovery may still be running)", req.Model))
		return
	}

	start := time.Now()
	var lastErr string
	var lastStatus int
	for _, cand := range candidates {
		status, errMsg, served := g.tryCandidate(w, r, cand, body, req.Stream)
		if served {
			log.Printf("chat: model=%q provider=%s upstream_model=%s status=%d latency=%s",
				req.Model, cand.provider, cand.model, status, time.Since(start).Round(time.Millisecond))
			return
		}
		if errMsg != "" {
			lastErr = errMsg
		}
		if status != 0 {
			lastStatus = status
		}
	}

	msg := "all providers exhausted"
	if lastErr != "" {
		msg += ": " + lastErr
	}
	code := http.StatusBadGateway
	switch lastStatus {
	case http.StatusTooManyRequests:
		code = http.StatusServiceUnavailable
	case http.StatusNotFound:
		code = http.StatusNotFound
	}
	writeError(w, code, msg)
}

func isAutoModel(model string) bool {
	lower := strings.ToLower(model)
	return lower == "auto" || lower == "auto/auto"
}

// routeCandidates resolves a client model string into an ordered list of
// (provider, model) candidates, strongest first.
func (g *Gateway) routeCandidates(model string) []candidate {
	cfg := g.Config()

	// "auto": every discovered free model, globally ranked.
	if isAutoModel(model) {
		var out []candidate
		for _, m := range g.registry.Ranked() {
			out = append(out, candidate{provider: m.Provider, model: m.ID})
		}
		return out
	}

	// "provider/model" (or "provider/auto"): the prefix must be a
	// configured provider name. Model IDs that themselves contain "/"
	// (e.g. OpenRouter) still work because the full string is matched
	// against the registry below when the prefix isn't a provider.
	if idx := strings.Index(model, "/"); idx > 0 {
		pname, rest := model[:idx], model[idx+1:]
		if pc := cfg.Provider(pname); pc != nil {
			if strings.ToLower(rest) == "auto" {
				var out []candidate
				for _, m := range g.registry.Ranked() {
					if m.Provider == pc.Name {
						out = append(out, candidate{provider: pc.Name, model: m.ID})
					}
				}
				return out
			}
			return []candidate{{provider: pc.Name, model: rest}}
		}
	}

	// Exact model ID: every provider that carries it, best first.
	if providers := g.registry.ProvidersFor(model); len(providers) > 0 {
		out := make([]candidate, 0, len(providers))
		for _, p := range providers {
			out = append(out, candidate{provider: p, model: model})
		}
		return out
	}

	// Not discovered (discovery pending/failed, or a model outside the
	// free-tier filters): the client named it explicitly, so try every
	// provider in config order.
	out := make([]candidate, 0, len(cfg.Providers))
	for i := range cfg.Providers {
		out = append(out, candidate{provider: cfg.Providers[i].Name, model: model})
	}
	return out
}

// tryCandidate serves one (provider, model) candidate, rotating through
// the provider's keys. served=true means the response was fully written
// to the client.
func (g *Gateway) tryCandidate(w http.ResponseWriter, r *http.Request, cand candidate, body []byte, stream bool) (int, string, bool) {
	cfg := g.Config()
	pc := cfg.Provider(cand.provider)
	if pc == nil {
		return 0, "unknown provider " + cand.provider, false
	}
	pool := g.Pool(cand.provider)
	if pool == nil {
		return 0, "no key pool for " + cand.provider, false
	}

	upBody := rewriteModel(body, cand.model)

	timeout := cfg.requestTimeout()
	if stream {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	keys := pool.Snapshot()
	if len(keys) == 0 {
		// Keyless provider (e.g. a local endpoint): single attempt.
		resp, err := g.doUpstream(ctx, pc, "", upBody)
		if err != nil {
			return 0, err.Error(), false
		}
		served, _, status, errMsg := g.handleResponse(w, resp, pool, nil, cand)
		return status, errMsg, served
	}

	var lastStatus int
	var lastErr string
	for attempt := 0; attempt < len(keys); attempt++ {
		key, err := pool.Next()
		if err != nil {
			return lastStatus, err.Error(), false
		}
		resp, err := g.doUpstream(ctx, pc, key.Key, upBody)
		if err != nil {
			pool.MarkCooldown(key, "Network error: "+err.Error())
			lastErr = err.Error()
			continue
		}
		served, retryable, status, errMsg := g.handleResponse(w, resp, pool, key, cand)
		if served {
			return status, "", true
		}
		if !retryable {
			return status, errMsg, false
		}
		lastStatus, lastErr = status, errMsg
	}
	return lastStatus, lastErr, false
}

// handleResponse processes one upstream response. Final responses (2xx or
// non-retryable client errors) are streamed to the client. Retryable
// failures (429/401/403/5xx) drain the body, cool the key down (honouring
// Retry-After when present), and let the caller try the next key.
func (g *Gateway) handleResponse(w http.ResponseWriter, resp *http.Response, pool *KeyPool, key *KeyState, cand candidate) (served, retryable bool, status int, errMsg string) {
	status = resp.StatusCode
	if key != nil {
		pool.ObserveQuota(key, resp.Header)
	}
	switch {
	case status >= 200 && status < 300:
		if key != nil {
			pool.MarkSuccess(key)
		}
		serveUpstream(w, resp)
		return true, false, status, ""
	case status == 429 || status == 401 || status == 403 || status >= 500:
		msg := readErrorSnippet(resp)
		reason := friendlyUpstreamError(status, msg)
		if key != nil {
			if d, ok := retryAfterDuration(resp.Header); ok {
				pool.MarkCooldownUntil(key, time.Now().Add(d), reason)
			} else {
				pool.MarkCooldown(key, reason)
			}
		}
		return false, true, status, fmt.Sprintf("%s: %s", cand.provider, reason)
	case status == 404:
		drainClose(resp)
		return false, false, status, fmt.Sprintf("%s: model not found", cand.provider)
	default:
		// 400 and other client errors: the key is fine, the request is
		// not. Pass the upstream error through untouched.
		serveUpstream(w, resp)
		return true, false, status, ""
	}
}

// friendlyUpstreamError renders a short, human-readable reason like
// "429 Rate Limit: rate limit reached" for status codes and upstream
// error bodies.
func friendlyUpstreamError(status int, msg string) string {
	var base string
	switch status {
	case http.StatusTooManyRequests:
		base = "429 Rate Limit"
	case http.StatusUnauthorized:
		base = "401 Invalid Key"
	case http.StatusForbidden:
		base = "403 Forbidden"
	default:
		if status >= 500 {
			base = fmt.Sprintf("%d Upstream Error", status)
		} else {
			base = fmt.Sprintf("HTTP %d", status)
		}
	}
	if msg == "" {
		return base
	}
	return base + ": " + msg
}

// readErrorSnippet reads a short human-readable message from an error
// response body (JSON {"error":{"message":...}} or plain text), then
// closes the body.
func readErrorSnippet(resp *http.Response) string {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	_ = resp.Body.Close()
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return ""
	}
	var wrap struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
	}
	if json.Unmarshal(body, &wrap) == nil {
		if wrap.Message != "" {
			return truncateStr(wrap.Message, 160)
		}
		if len(wrap.Error) > 0 {
			var inner struct {
				Message string `json:"message"`
			}
			if json.Unmarshal(wrap.Error, &inner) == nil && inner.Message != "" {
				return truncateStr(inner.Message, 160)
			}
			var asString string
			if json.Unmarshal(wrap.Error, &asString) == nil && asString != "" {
				return truncateStr(asString, 160)
			}
		}
	}
	return truncateStr(trimmed, 160)
}

func truncateStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// retryAfterDuration parses a numeric Retry-After header (seconds),
// capped at one hour.
func retryAfterDuration(h http.Header) (time.Duration, bool) {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0, false
	}
	secs, err := strconv.Atoi(v)
	if err != nil || secs <= 0 {
		return 0, false
	}
	d := time.Duration(secs) * time.Second
	if d > time.Hour {
		d = time.Hour
	}
	return d, true
}

func (g *Gateway) doUpstream(ctx context.Context, pc *ProviderConfig, apiKey string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pc.BaseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	return g.client.Do(req)
}

// serveUpstream streams an upstream response to the client, flushing every
// chunk so SSE streams stay low-latency.
func serveUpstream(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()
	for _, h := range []string{"Content-Type", "Cache-Control"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(&flushWriter{w: w}, resp.Body)
}

type flushWriter struct {
	w http.ResponseWriter
	f http.Flusher
}

func (f *flushWriter) Write(p []byte) (int, error) {
	if f.f == nil {
		f.f, _ = f.w.(http.Flusher)
	}
	n, err := f.w.Write(p)
	if f.f != nil {
		f.f.Flush()
	}
	return n, err
}

func drainClose(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
}

// rewriteModel swaps the "model" field of a chat-completions body for the
// concrete upstream model ID, preserving every other field untouched.
func rewriteModel(body []byte, model string) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return body
	}
	mb, err := json.Marshal(model)
	if err != nil {
		return body
	}
	m["model"] = mb
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

func (g *Gateway) HandleModels(w http.ResponseWriter, r *http.Request) {
	ranked := g.registry.Ranked()
	type modelObj struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	data := make([]modelObj, 0, len(ranked)+1)
	data = append(data, modelObj{ID: "auto", Object: "model", Created: g.startTime.Unix(), OwnedBy: "llm-gateway"})
	for _, m := range ranked {
		data = append(data, modelObj{ID: m.ID, Object: "model", Created: g.startTime.Unix(), OwnedBy: m.Provider})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

// HandleStatus reports the human-facing health of the gateway: an
// overall summary banner, per-provider/key status with friendly error
// reasons and cooldown countdowns, quota/usage counters (per key and
// aggregated), and the ranked free-model list. It deliberately exposes
// no low-level server metrics.
func (g *Gateway) HandleStatus(w http.ResponseWriter, r *http.Request) {
	cfg := g.Config()

	type keyInfo struct {
		KeyPrefix         string     `json:"key_prefix"`
		Healthy           bool       `json:"healthy"`
		CooldownRemaining int64      `json:"cooldown_remaining_sec"`
		Error             string     `json:"error,omitempty"`
		Requests          int64      `json:"requests"`
		RequestsToday     int64      `json:"requests_today"`
		Successes         int64      `json:"successes"`
		Errors            int64      `json:"errors"`
		Quota             *QuotaInfo `json:"quota,omitempty"`
	}
	type totals struct {
		Requests          int64 `json:"requests"`
		RequestsToday     int64 `json:"requests_today"`
		Successes         int64 `json:"successes"`
		Errors            int64 `json:"errors"`
		RemainingRequests *int  `json:"remaining_requests,omitempty"` // sum of keys that report it
	}
	type providerInfo struct {
		Name         string    `json:"name"`
		BaseURL      string    `json:"base_url"`
		Status       string    `json:"status"` // healthy | degraded | error | manual | keyless
		Discovery    string    `json:"last_discovery"`
		ManualModels []string  `json:"manual_models,omitempty"`
		Totals       totals    `json:"totals"`
		Keys         []keyInfo `json:"keys"`
	}

	health := g.registry.ProviderHealth()
	now := time.Now()
	providers := make([]providerInfo, 0, len(cfg.Providers))
	var issues []string
	var global totals
	var gRemainSum, gRemainKnown int

	for i := range cfg.Providers {
		pc := &cfg.Providers[i]
		pi := providerInfo{
			Name:         pc.Name,
			BaseURL:      pc.BaseURL,
			Discovery:    health[pc.Name],
			ManualModels: pc.ManualModels,
			Keys:         []keyInfo{}, // never serialize as null
		}
		if pi.Discovery == "" {
			pi.Discovery = "pending"
		}

		var remSum int
		remKnown := false
		healthyKeys, cooldownKeys := 0, 0
		if pool := g.Pool(pc.Name); pool != nil {
			for _, k := range pool.Snapshot() {
				ki := keyInfo{
					KeyPrefix:     maskKey(k.Key),
					Healthy:       k.Healthy(now),
					Requests:      k.Requests,
					RequestsToday: k.RequestsToday,
					Successes:     k.Successes,
					Errors:        k.Errors,
					Quota:         k.Quota(),
				}
				if !ki.Healthy {
					cooldownKeys++
					ki.Error = k.LastError
					if rem := time.Until(k.CooldownUntil); rem > 0 {
						// Round up so the UI countdown never shows 0
						// while the key is still cooling down.
						ki.CooldownRemaining = int64((rem + time.Second - 1) / time.Second)
					}
					reason := k.LastError
					if reason == "" {
						reason = "cooldown"
					}
					issues = append(issues, fmt.Sprintf("%s key %s: %s (%ds)",
						pc.Name, ki.KeyPrefix, reason, ki.CooldownRemaining))
				} else {
					healthyKeys++
				}
				if k.RemainingRequests != nil {
					remSum += *k.RemainingRequests
					remKnown = true
				}
				pi.Totals.Requests += k.Requests
				pi.Totals.RequestsToday += k.RequestsToday
				pi.Totals.Successes += k.Successes
				pi.Totals.Errors += k.Errors
				pi.Keys = append(pi.Keys, ki)
			}
		}
		if remKnown {
			pi.Totals.RemainingRequests = &remSum
		}

		// Provider-level status.
		switch {
		case len(pi.Keys) == 0:
			if len(pc.ManualModels) > 0 {
				pi.Status = "manual"
			} else {
				pi.Status = "keyless"
			}
		case cooldownKeys == len(pi.Keys):
			pi.Status = "error"
		case cooldownKeys > 0 || healthyKeys == 0:
			pi.Status = "degraded"
		default:
			pi.Status = "healthy"
		}

		// Discovery failures are an alert unless the provider is
		// intentionally covered by manually added models.
		d := pi.Discovery
		isOK := strings.HasPrefix(d, "ok") || d == "pending"
		isManualOnly := strings.HasPrefix(d, "manual only")
		switch {
		case isOK, isManualOnly:
			// "ok" is healthy; "manual only" is an intentional fallback
			// (the card shows the discovery note) — neither alerts.
		default:
			issues = append(issues, fmt.Sprintf("%s: discovery failed (%s)", pc.Name, d))
			if pi.Status == "healthy" || pi.Status == "manual" || pi.Status == "keyless" {
				pi.Status = "degraded"
			}
		}

		providers = append(providers, pi)
		global.Requests += pi.Totals.Requests
		global.RequestsToday += pi.Totals.RequestsToday
		global.Successes += pi.Totals.Successes
		global.Errors += pi.Totals.Errors
		if pi.Totals.RemainingRequests != nil {
			gRemainSum += *pi.Totals.RemainingRequests
			gRemainKnown++
		}
	}
	if gRemainKnown > 0 {
		global.RemainingRequests = &gRemainSum
	}

	// Overall status: worst provider wins.
	status := "ok"
	if len(providers) == 0 {
		status = "error"
		issues = append(issues, "no providers configured")
	}
	for _, p := range providers {
		switch p.Status {
		case "error":
			status = "error"
		case "degraded":
			if status == "ok" {
				status = "degraded"
			}
		}
	}
	summary := "All Systems Operational"
	if status != "ok" {
		summary = strings.Join(issues, " · ")
		if summary == "" {
			summary = "Degraded"
		}
		summary = truncateStr(summary, 400)
	}

	ranked := g.registry.Ranked()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":             status,
		"summary":            summary,
		"last_discovery":     g.registry.LastDiscovery().Format(time.RFC3339),
		"free_models_count":  len(ranked),
		"totals":             global,
		"providers":          providers,
		"ranked_free_models": ranked,
	})
}

func maskKey(k string) string {
	if len(k) <= 8 {
		return "***"
	}
	return k[:4] + "..." + k[len(k)-4:]
}
