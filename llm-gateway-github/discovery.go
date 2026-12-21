package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type pricingInfo struct {
	Prompt     string `json:"prompt"`
	Completion string `json:"completion"`
}

type modelListResponse struct {
	Data []struct {
		ID      string       `json:"id"`
		Pricing *pricingInfo `json:"pricing"`
	} `json:"data"`
}

// DiscoveryLoop runs discovery immediately, then on the configured
// interval (default 6 hours).
func (g *Gateway) DiscoveryLoop() {
	g.DiscoverAll()
	interval := g.Config().discoveryInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		g.DiscoverAll()
	}
}

// DiscoverAll queries every provider in parallel and rebuilds the ranked
// free-model registry.
func (g *Gateway) DiscoverAll() {
	g.discover(nil)
}

// DiscoverOne refreshes a single provider without dropping the other
// providers' models from the registry. Returns an error for unknown names.
func (g *Gateway) DiscoverOne(name string) error {
	if g.Config().Provider(name) == nil {
		return fmt.Errorf("unknown provider %q", name)
	}
	g.discover([]string{name})
	return nil
}

// discover refreshes the targeted providers (all when only == nil),
// unions each provider's discovered free models with its manually added
// models, and rebuilds the registry atomically. When only some providers
// are refreshed, the other providers' current entries are carried over.
func (g *Gateway) discover(only []string) {
	cfg := g.Config()

	targets := make(map[string]bool, len(cfg.Providers))
	for i := range cfg.Providers {
		name := cfg.Providers[i].Name
		if only == nil || containsStr(only, name) {
			targets[name] = true
		}
	}

	// For a partial refresh, keep the entries of providers not targeted.
	keep := make(map[string][]RankedModel)
	prevHealth := make(map[string]string)
	if only != nil {
		for _, m := range g.registry.Ranked() {
			if !targets[m.Provider] {
				keep[m.Provider] = append(keep[m.Provider], m)
			}
		}
		prevHealth = g.registry.ProviderHealth()
	}

	type result struct {
		name   string
		ids    []string // discovered free models (nil = fetch failed)
		status string
		manual []string
	}
	var targetsList []*ProviderConfig
	for i := range cfg.Providers {
		if targets[cfg.Providers[i].Name] {
			targetsList = append(targetsList, &cfg.Providers[i])
		}
	}
	results := make(chan result, len(targetsList))
	var wg sync.WaitGroup
	for _, pc := range targetsList {
		wg.Add(1)
		go func(pc *ProviderConfig) {
			defer wg.Done()
			ids, status := g.fetchFreeModels(pc, g.Pool(pc.Name))
			results <- result{name: pc.Name, ids: ids, status: status, manual: pc.ManualModels}
		}(pc)
	}
	wg.Wait()
	close(results)

	var all []RankedModel
	health := make(map[string]string, len(cfg.Providers))
	if only != nil {
		for k, v := range prevHealth {
			health[k] = v
		}
	}
	for res := range results {
		pc := cfg.Provider(res.name)
		manual := res.manual
		if pc != nil {
			manual = pc.ManualModels
		}

		// Union discovered + manual models, deduped case-insensitively.
		seen := make(map[string]bool, len(res.ids)+len(manual))
		ids := make([]string, 0, len(res.ids)+len(manual))
		for _, id := range append(append([]string{}, res.ids...), manual...) {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			low := strings.ToLower(id)
			if seen[low] {
				continue
			}
			seen[low] = true
			ids = append(ids, id)
		}

		status := res.status
		if res.ids == nil && len(manual) > 0 {
			// Fetch failed but the operator supplied models by hand.
			status = "manual only (fetch: " + res.status + ")"
		}
		health[res.name] = status

		if len(ids) == 0 {
			log.Printf("discovery: provider %q: %s (0 models)", res.name, status)
			continue
		}
		log.Printf("discovery: provider %q: %d models (%s)", res.name, len(ids), status)
		for _, id := range ids {
			all = append(all, RankedModel{
				ID:       id,
				Provider: res.name,
				Score:    ScoreModel(id, cfg.priorityIndex),
			})
		}
	}
	for prov, models := range keep {
		for _, m := range models {
			// Rescore with the current priority index in case the
			// ranking changed since these were last built.
			m.Score = ScoreModel(m.ID, cfg.priorityIndex)
			all = append(all, m)
		}
		if _, ok := health[prov]; !ok {
			health[prov] = prevHealth[prov]
		}
	}
	g.registry.Rebuild(all, health)
	g.markFirstDiscovery()
}

func containsStr(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// fetchFreeModels returns the free model IDs for one provider, or nil on
// failure. It draws a key from the provider's round-robin pool and applies
// the provider's free-tier rules.
func (g *Gateway) fetchFreeModels(pc *ProviderConfig, pool *KeyPool) ([]string, string) {
	var key *KeyState
	if pool != nil {
		if k, err := pool.Next(); err == nil {
			key = k
		}
	}
	apiKey := ""
	if key != nil {
		apiKey = key.Key
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pc.BaseURL+pc.modelsEndpoint(), nil)
	if err != nil {
		return nil, err.Error()
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		if key != nil {
			pool.MarkCooldown(key, "discovery: "+err.Error())
		}
		return nil, "request error: " + err.Error()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if key != nil {
			pool.MarkCooldown(key, fmt.Sprintf("discovery HTTP %d", resp.StatusCode))
		}
		return nil, fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	var list modelListResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&list); err != nil {
		return nil, "decode: " + err.Error()
	}
	if key != nil {
		pool.MarkSuccess(key)
	}

	free := make([]string, 0, len(list.Data))
	for _, m := range list.Data {
		if m.ID == "" {
			continue
		}
		if isFreeModel(pc, m.ID, m.Pricing) {
			free = append(free, m.ID)
		}
	}
	return free, "ok"
}

// isFreeModel applies a provider's free-tier rules to one discovered model.
func isFreeModel(pc *ProviderConfig, id string, pricing *pricingInfo) bool {
	if !pc.FreeOnly {
		return true
	}
	// Pricing-metadata providers (OpenRouter): free only when both the
	// prompt and completion prices are exactly zero.
	if pc.PricingFilter && pricing != nil {
		return isZeroPrice(pricing.Prompt) && isZeroPrice(pricing.Completion)
	}
	if strings.HasSuffix(id, ":free") {
		return true
	}
	if len(pc.allowRes) > 0 {
		matched := false
		for _, re := range pc.allowRes {
			if re.MatchString(id) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, re := range pc.denyRes {
		if re.MatchString(id) {
			return false
		}
	}
	return true
}

func isZeroPrice(s string) bool {
	if s == "" {
		return false
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return err == nil && v == 0
}
