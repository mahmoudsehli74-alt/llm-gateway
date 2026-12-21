package main

import (
	"sort"
	"sync"
	"time"
)

// RankedModel is one discovered free model on one provider, with its
// strength score.
type RankedModel struct {
	ID       string  `json:"id"`
	Provider string  `json:"provider"`
	Score    float64 `json:"score"`
}

// Registry holds the globally ranked list of discovered free models.
// It is rebuilt atomically on every discovery pass.
type Registry struct {
	mu             sync.RWMutex
	ranked         []RankedModel
	byID           map[string][]string // model id -> provider names, best first
	lastDiscovery  time.Time
	providerHealth map[string]string // provider -> last discovery status
}

func NewRegistry() *Registry {
	return &Registry{
		byID:           make(map[string][]string),
		providerHealth: make(map[string]string),
	}
}

// Rebuild replaces the ranked list with freshly discovered models.
func (r *Registry) Rebuild(models []RankedModel, health map[string]string) {
	sort.SliceStable(models, func(i, j int) bool {
		if models[i].Score != models[j].Score {
			return models[i].Score > models[j].Score
		}
		return models[i].ID < models[j].ID
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ranked = models
	r.byID = make(map[string][]string)
	for _, m := range models {
		r.byID[m.ID] = append(r.byID[m.ID], m.Provider)
	}
	r.lastDiscovery = time.Now()
	if health != nil {
		r.providerHealth = health
	}
}

// Ranked returns a copy of the full ranked list, strongest first.
func (r *Registry) Ranked() []RankedModel {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RankedModel, len(r.ranked))
	copy(out, r.ranked)
	return out
}

// ProvidersFor returns the providers that carry a model, best first.
func (r *Registry) ProvidersFor(id string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.byID[id]))
	copy(out, r.byID[id])
	return out
}

func (r *Registry) LastDiscovery() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastDiscovery
}

func (r *Registry) ProviderHealth() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(r.providerHealth))
	for k, v := range r.providerHealth {
		out[k] = v
	}
	return out
}
