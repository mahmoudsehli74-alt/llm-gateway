package main

import (
	"math"
	"regexp"
	"strconv"
	"strings"
)

var (
	// Matches parameter-size tokens like "70b", "32b", "1.5b".
	paramSizeRe = regexp.MustCompile(`(\d+(?:\.\d+)?)\s*b\b`)
	// Matches bare numbers (used for generation extraction).
	numberRe = regexp.MustCompile(`\d+(?:\.\d+)?`)
)

// ScoreModel assigns a strength score to a model ID. Higher is stronger.
// It implements the two-layer hybrid ranking:
//
//  1. Built-in heuristic: capability family, parameter size, generation.
//  2. Manual override: models in the config's priority_models list get a
//     bonus so large that they always outrank every heuristic score,
//     in the exact order listed.
func ScoreModel(id string, priority map[string]int) float64 {
	lower := strings.ToLower(id)
	score := 100.0

	// Layer 2: manual priority override — always wins, in listed order.
	// The bonus is large enough that even a 10,000-entry priority list
	// still outranks every heuristic score.
	if idx, ok := priority[lower]; ok {
		score += 1_000_000_000 - float64(idx)*100_000
	}

	// Layer 1a: capability family. Note mini/lite/etc. are deliberately
	// PENALIZED so a full-size model outranks its smaller sibling.
	switch {
	case containsAny(lower, "reasoning", "thinking", "o1", "o3", "r1", "deepseek", "pro", "max", "ultra"):
		score += 50
	case containsAny(lower, "flash", "medium", "plus"):
		score += 30
	case containsAny(lower, "mini", "lite", "nano", "small", "air"):
		score -= 10
	case containsAny(lower, "tiny"):
		score -= 20
	}

	// Layer 1b: parameter size (70b > 32b > 8b ...), capped.
	if m := paramSizeRe.FindStringSubmatch(lower); m != nil {
		if size, err := strconv.ParseFloat(m[1], 64); err == nil {
			score += math.Min(size, 120)
		}
	}

	// Layer 1c: generation — newer generations win ties.
	score += extractGeneration(lower) * 5

	return score
}

// extractGeneration returns the largest version-like number in the ID
// (e.g. 2.5 from "gemini-2.5-flash", 3.3 from "llama-3.3-70b-versatile").
// Parameter-size tokens are stripped first so "70b" isn't read as gen 70.
func extractGeneration(lower string) float64 {
	cleaned := paramSizeRe.ReplaceAllString(lower, " ")
	best := 0.0
	for _, m := range numberRe.FindAllString(cleaned, -1) {
		if v, err := strconv.ParseFloat(m, 64); err == nil && v > best {
			best = v
		}
	}
	return best
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
