package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"io"
	"net/http"
	"os"
)

// uiHTML is the entire single-file Web UI (HTML+CSS+JS), embedded directly
// into the binary at compile time. No external framework, no Node build step.
//
//go:embed ui.html
var uiHTML []byte

// HandleUI serves the embedded management UI. The whole gateway is
// unauthenticated: the UI makes plain same-origin calls to /v1/status,
// /v1/config, and /v1/discover with no Authorization header required.
func (g *Gateway) HandleUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(uiHTML)
}

// HandleConfig implements GET /v1/config (read the active config) and
// POST /v1/config (validate, atomically write to disk, and hot-reload).
func (g *Gateway) HandleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g.Config())
	case http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, g.Config().maxBody()))
		if err != nil {
			writeError(w, http.StatusBadRequest, "read body: "+err.Error())
			return
		}
		var incoming Config
		if err := json.Unmarshal(body, &incoming); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
		if err := incoming.validate(); err != nil {
			writeError(w, http.StatusBadRequest, "invalid config: "+err.Error())
			return
		}
		if g.configPath == "" {
			writeError(w, http.StatusInternalServerError, "gateway started without a config file path; cannot persist changes")
			return
		}
		data, err := json.MarshalIndent(&incoming, "", "  ")
		if err != nil {
			writeError(w, http.StatusInternalServerError, "marshal: "+err.Error())
			return
		}
		// Atomic write: replace via temp file + rename so a crash mid-write
		// never leaves a truncated config. Permissions are preserved.
		if err := atomicWriteConfig(g.configPath, data); err != nil {
			writeError(w, http.StatusInternalServerError, "write config: "+err.Error())
			return
		}
		// Hot-reload in memory without dropping active requests.
		g.Reload(g.configPath)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "reloaded": true})
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// HandleDiscover triggers an immediate free-model discovery pass.
//
// Optional JSON body:
//
//	{"provider": "groq"}  refresh only that provider (others are kept)
//	{"wait": true}        run the pass synchronously and return the result
func (g *Gateway) HandleDiscover(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		Provider string `json:"provider"`
		Wait     bool   `json:"wait"`
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(bytes.TrimSpace(body), &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
	}
	if req.Provider != "" && g.Config().Provider(req.Provider) == nil {
		writeError(w, http.StatusBadRequest, "unknown provider "+req.Provider)
		return
	}

	run := func() {
		if req.Provider != "" {
			_ = g.DiscoverOne(req.Provider)
		} else {
			g.DiscoverAll()
		}
	}
	if req.Wait {
		run()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":            "done",
			"provider":          req.Provider,
			"free_models_count": len(g.registry.Ranked()),
			"health":            g.registry.ProviderHealth(),
		})
		return
	}
	go run()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "triggered", "provider": req.Provider})
}

// atomicWriteConfig writes data to path via a temp file + rename, preserving
// the original file's permission bits.
func atomicWriteConfig(path string, data []byte) error {
	fi, err := os.Stat(path)
	mode := os.FileMode(0o640)
	if err == nil {
		mode = fi.Mode().Perm()
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
