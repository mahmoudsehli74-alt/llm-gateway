// Command llm-gateway is an ultra-lightweight, self-hosted LLM API gateway
// with smart free-tier routing, key rotation, and automatic failover.
//
// It targets low-resource Linux VPS hosts: a single static Go binary,
// stdlib-only (zero external dependencies), and a soft memory ceiling
// that keeps RSS comfortably under 35 MB.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", envOr("CONFIG_PATH", "config.json"), "path to config.json")
	flag.Parse()

	// Soft memory ceiling: keep the process comfortably under the 35 MB
	// target even under bursty load. The systemd unit also sets
	// GOMEMLIMIT and a hard MemoryMax as a backstop.
	debug.SetMemoryLimit(40 << 20)
	debug.SetGCPercent(50)

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	gw := NewGateway(cfg, *configPath)

	// Model discovery runs in the background: immediately, then on the
	// configured interval (default 6h). The HTTP server starts right away;
	// "auto" requests wait briefly for the first discovery pass.
	go gw.DiscoveryLoop()

	mux := gw.mux()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// Hot reload: SIGHUP (systemctl reload) and config-file mtime watcher.
	go gw.WatchConfig(*configPath)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		for sig := range sigCh {
			if sig == syscall.SIGHUP {
				log.Printf("SIGHUP received, reloading config")
				gw.Reload(*configPath)
				continue
			}
			log.Printf("shutdown signal: %v", sig)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := srv.Shutdown(ctx); err != nil {
				log.Printf("shutdown: %v", err)
			}
			os.Exit(0)
		}
	}()

	log.Printf("llm-gateway listening on %s (%d providers)", cfg.ListenAddr, len(cfg.Providers))
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
