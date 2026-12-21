package main

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrNoKeys      = errors.New("no API keys configured")
	ErrAllCooldown = errors.New("all API keys in cooldown")
)

// KeyState tracks one API key: its cooldown window, lifetime and daily
// counters, and the last rate-limit headers the upstream reported.
type KeyState struct {
	Key           string
	CooldownUntil time.Time
	LastError     string
	Requests      int64
	Successes     int64
	Errors        int64

	// Daily counter, reset at local midnight.
	RequestsToday int64
	Today         string // "2006-01-02" the counters belong to

	// Last-observed upstream rate-limit headers (nil = never reported).
	RemainingRequests *int
	LimitRequests     *int
	RemainingTokens   *int
	LimitTokens       *int
}

func (k *KeyState) Healthy(now time.Time) bool {
	return !now.Before(k.CooldownUntil)
}

// touchDay rolls the daily counters over when the local date changes.
func (k *KeyState) touchDay() {
	today := time.Now().Format("2006-01-02")
	if k.Today != today {
		k.Today = today
		k.RequestsToday = 0
	}
}

// Quota returns the last-observed rate-limit numbers, or nil if the
// upstream never sent any.
func (k *KeyState) Quota() *QuotaInfo {
	if k.RemainingRequests == nil && k.LimitRequests == nil &&
		k.RemainingTokens == nil && k.LimitTokens == nil {
		return nil
	}
	return &QuotaInfo{
		RemainingRequests: k.RemainingRequests,
		LimitRequests:     k.LimitRequests,
		RemainingTokens:   k.RemainingTokens,
		LimitTokens:       k.LimitTokens,
	}
}

// QuotaInfo is the JSON view of one key's rate-limit headers.
type QuotaInfo struct {
	RemainingRequests *int `json:"remaining_requests,omitempty"`
	LimitRequests     *int `json:"limit_requests,omitempty"`
	RemainingTokens   *int `json:"remaining_tokens,omitempty"`
	LimitTokens       *int `json:"limit_tokens,omitempty"`
}

// KeyPool is a thread-safe round-robin pool of API keys for one provider.
// Keys that hit 429/401/403/5xx (or a network error) are cooled down and
// skipped until the cooldown expires.
type KeyPool struct {
	mu       sync.Mutex
	keys     []*KeyState
	next     int
	cooldown time.Duration
}

func NewKeyPool(keys []string, cooldown time.Duration) *KeyPool {
	p := &KeyPool{cooldown: cooldown}
	for _, k := range keys {
		if k == "" {
			continue
		}
		p.keys = append(p.keys, &KeyState{Key: k})
	}
	return p
}

// Next returns the next healthy key in round-robin order.
func (p *KeyPool) Next() (*KeyState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.keys)
	if n == 0 {
		return nil, ErrNoKeys
	}
	now := time.Now()
	for i := 0; i < n; i++ {
		idx := (p.next + i) % n
		k := p.keys[idx]
		if !k.Healthy(now) {
			continue
		}
		p.next = (idx + 1) % n
		k.touchDay()
		k.Requests++
		k.RequestsToday++
		return k, nil
	}
	return nil, ErrAllCooldown
}

// MarkCooldown puts a key into cooldown with a human-readable reason.
func (p *KeyPool) MarkCooldown(k *KeyState, reason string) {
	p.MarkCooldownUntil(k, time.Now().Add(p.cooldown), reason)
}

// MarkCooldownUntil puts a key into cooldown until an exact instant
// (used when the upstream sends a Retry-After header).
func (p *KeyPool) MarkCooldownUntil(k *KeyState, until time.Time, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	k.CooldownUntil = until
	k.LastError = reason
	k.touchDay()
	k.Errors++
}

func (p *KeyPool) MarkSuccess(k *KeyState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	k.touchDay()
	k.Successes++
}

// ObserveQuota records the rate-limit headers of an upstream response on
// the key. Absent headers leave the previous values untouched.
func (p *KeyPool) ObserveQuota(k *KeyState, h http.Header) {
	remReq := parseIntHeader(h, "x-ratelimit-remaining-requests", "x-ratelimit-remaining")
	limReq := parseIntHeader(h, "x-ratelimit-limit-requests", "x-ratelimit-limit")
	remTok := parseIntHeader(h, "x-ratelimit-remaining-tokens")
	limTok := parseIntHeader(h, "x-ratelimit-limit-tokens")
	if remReq == nil && limReq == nil && remTok == nil && limTok == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	k.touchDay()
	if remReq != nil {
		k.RemainingRequests = remReq
	}
	if limReq != nil {
		k.LimitRequests = limReq
	}
	if remTok != nil {
		k.RemainingTokens = remTok
	}
	if limTok != nil {
		k.LimitTokens = limTok
	}
}

func parseIntHeader(h http.Header, names ...string) *int {
	for _, n := range names {
		if v := h.Get(n); v != "" {
			if v = strings.TrimSpace(v); v != "" {
				if n, err := strconv.Atoi(v); err == nil {
					return &n
				}
			}
		}
	}
	return nil
}

// Snapshot returns a copy of all key states (for /v1/status). The quota
// pointers are shared with the live state but are never mutated in place,
// only replaced, so the copy stays consistent.
func (p *KeyPool) Snapshot() []KeyState {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]KeyState, len(p.keys))
	for i, k := range p.keys {
		out[i] = *k
	}
	return out
}

// MergeFrom carries cooldown/error/usage/quota state over from an old
// pool so a config reload doesn't reset keys that are mid-cooldown or
// lose their counters.
func (p *KeyPool) MergeFrom(old *KeyPool) {
	if old == nil {
		return
	}
	old.mu.Lock()
	byKey := make(map[string]*KeyState, len(old.keys))
	for _, k := range old.keys {
		byKey[k.Key] = k
	}
	old.mu.Unlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.keys {
		if o, ok := byKey[k.Key]; ok {
			k.CooldownUntil = o.CooldownUntil
			k.LastError = o.LastError
			k.Requests = o.Requests
			k.Successes = o.Successes
			k.Errors = o.Errors
			k.RequestsToday = o.RequestsToday
			k.Today = o.Today
			k.RemainingRequests = o.RemainingRequests
			k.LimitRequests = o.LimitRequests
			k.RemainingTokens = o.RemainingTokens
			k.LimitTokens = o.LimitTokens
		}
	}
}
