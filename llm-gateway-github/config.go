package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
)

// ProviderConfig describes one OpenAI-compatible upstream provider.
// A provider may carry unlimited API keys; free-tier membership of its
// models is decided by the rules below.
type ProviderConfig struct {
	Name              string   `json:"name"`
	BaseURL           string   `json:"base_url"`
	APIKeys           []string `json:"api_keys"`
	FreeOnly          bool     `json:"free_only"`
	PricingFilter     bool     `json:"pricing_filter"`
	FreeAllowPatterns []string `json:"free_allow_patterns"`
	FreeDenyPatterns  []string `json:"free_deny_patterns"`
	CooldownSec       int      `json:"cooldown_sec"`
	ModelsEndpoint    string   `json:"models_endpoint"`

	// ManualModels are model IDs the operator added by hand. They are
	// always included in the active pool and ranking, bypassing the
	// free-tier filters — the fallback for providers with no /models
	// endpoint or failed discovery.
	ManualModels []string `json:"manual_models,omitempty"`

	// Compiled at load time.
	allowRes []*regexp.Regexp
	denyRes  []*regexp.Regexp
}

func (p *ProviderConfig) cooldown() time.Duration {
	if p.CooldownSec > 0 {
		return time.Duration(p.CooldownSec) * time.Second
	}
	return 60 * time.Second
}

func (p *ProviderConfig) modelsEndpoint() string {
	if p.ModelsEndpoint != "" {
		return p.ModelsEndpoint
	}
	return "/models"
}

// Config is the full gateway configuration. Configs are immutable after
// LoadConfig returns; Reload swaps in a fresh one.
//
// The gateway exposes all endpoints on the local interface only (default
// 127.0.0.1:8080) and deliberately ships WITHOUT authentication: bind it to
// localhost and front it with an authenticated reverse proxy (or keep it on a
// trusted network) rather than exposing it publicly.
type Config struct {
	ListenAddr             string           `json:"listen_addr"`
	RequestTimeoutSec      int              `json:"request_timeout_sec"`
	DiscoveryIntervalHours int              `json:"discovery_interval_hours"`
	MaxBodyBytes           int64            `json:"max_body_bytes"`
	PriorityModels         []string         `json:"priority_models"`
	Providers              []ProviderConfig `json:"providers"`

	// Derived at load time: lower-cased model ID -> priority rank.
	priorityIndex map[string]int
}

func (c *Config) requestTimeout() time.Duration {
	if c.RequestTimeoutSec > 0 {
		return time.Duration(c.RequestTimeoutSec) * time.Second
	}
	return 120 * time.Second
}

func (c *Config) discoveryInterval() time.Duration {
	if c.DiscoveryIntervalHours > 0 {
		return time.Duration(c.DiscoveryIntervalHours) * time.Hour
	}
	return 6 * time.Hour
}

func (c *Config) maxBody() int64 {
	if c.MaxBodyBytes > 0 {
		return c.MaxBodyBytes
	}
	return 4 << 20 // 4 MiB
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) validate() error {
	if c.ListenAddr == "" {
		c.ListenAddr = "127.0.0.1:8080"
	}
	if len(c.Providers) == 0 {
		return fmt.Errorf("at least one provider is required")
	}
	c.priorityIndex = make(map[string]int, len(c.PriorityModels))
	for i, m := range c.PriorityModels {
		c.priorityIndex[strings.ToLower(strings.TrimSpace(m))] = i
	}
	seen := make(map[string]bool, len(c.Providers))
	for i := range c.Providers {
		p := &c.Providers[i]
		if p.Name == "" {
			return fmt.Errorf("provider #%d: name is required", i)
		}
		if seen[p.Name] {
			return fmt.Errorf("provider %q: duplicate name", p.Name)
		}
		seen[p.Name] = true
		if p.BaseURL == "" {
			return fmt.Errorf("provider %q: base_url is required", p.Name)
		}
		p.BaseURL = strings.TrimRight(p.BaseURL, "/")
		// Normalize manual models: trim, drop empties, dedupe
		// case-insensitively while preserving first-seen casing.
		seenModels := make(map[string]bool, len(p.ManualModels))
		norm := p.ManualModels[:0]
		for _, m := range p.ManualModels {
			m = strings.TrimSpace(m)
			if m == "" {
				continue
			}
			low := strings.ToLower(m)
			if seenModels[low] {
				continue
			}
			seenModels[low] = true
			norm = append(norm, m)
		}
		p.ManualModels = norm
		for _, pat := range p.FreeAllowPatterns {
			re, err := regexp.Compile(pat)
			if err != nil {
				return fmt.Errorf("provider %q: bad allow pattern %q: %w", p.Name, pat, err)
			}
			p.allowRes = append(p.allowRes, re)
		}
		for _, pat := range p.FreeDenyPatterns {
			re, err := regexp.Compile(pat)
			if err != nil {
				return fmt.Errorf("provider %q: bad deny pattern %q: %w", p.Name, pat, err)
			}
			p.denyRes = append(p.denyRes, re)
		}
	}
	return nil
}

// Provider returns the config for a provider name, or nil.
func (c *Config) Provider(name string) *ProviderConfig {
	for i := range c.Providers {
		if c.Providers[i].Name == name {
			return &c.Providers[i]
		}
	}
	return nil
}
