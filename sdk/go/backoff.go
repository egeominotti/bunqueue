package bunqueue

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

// BackoffOptions configures structured retry backoff on a job (fixed,
// exponential, or a custom type resolved by WorkerOptions.BackoffStrategy).
// Nil pointer fields are omitted on the wire.
type BackoffOptions struct {
	Type     string   `json:"type" msgpack:"type"`
	Delay    *int     `json:"delay,omitempty" msgpack:"delay,omitempty"`
	MaxDelay *int     `json:"maxDelay,omitempty" msgpack:"maxDelay,omitempty"`
	Jitter   *float64 `json:"jitter,omitempty" msgpack:"jitter,omitempty"`
}

// BackoffStrategy computes a custom retry delay in milliseconds when a job
// with a non-built-in backoff type fails before exhausting its attempts.
// Return >= 0 for an explicit retryDelay in ms, or -1 to abort retries
// immediately (unrecoverable). Returning < -1 or panicking emits a worker
// "error" event and falls back to broker backoff.
type BackoffStrategy func(attemptsMade int, backoffType string, err error, job *Job) int

func (b BackoffOptions) wireValue() (map[string]any, error) {
	if strings.TrimSpace(b.Type) == "" {
		return nil, fmt.Errorf("backoff.type must be a non-empty string")
	}
	var jitter float64
	hasJitter := b.Jitter != nil
	if hasJitter {
		parsed, err := parseBackoffJitter(*b.Jitter)
		if err != nil {
			return nil, err
		}
		jitter = parsed
	}
	out := map[string]any{
		"type": b.Type,
	}
	if b.Delay != nil {
		out["delay"] = int64(*b.Delay)
	}
	if b.MaxDelay != nil {
		out["maxDelay"] = int64(*b.MaxDelay)
	}
	if hasJitter {
		out["jitter"] = jitter
	}
	return out, nil
}

func backoffOptionToWire(value any) (any, bool, error) {
	if value == nil {
		return nil, false, nil
	}
	switch v := value.(type) {
	case BackoffOptions:
		wireVal, err := v.wireValue()
		if err != nil {
			return nil, false, err
		}
		return wireVal, true, nil
	case *BackoffOptions:
		if v == nil {
			return nil, false, nil
		}
		wireVal, err := v.wireValue()
		if err != nil {
			return nil, false, err
		}
		return wireVal, true, nil
	case map[string]any:
		if v == nil {
			return nil, false, nil
		}
		out, err := validateBackoffMap(v)
		if err != nil {
			return nil, false, err
		}
		return out, true, nil
	case JobOptions:
		if v == nil {
			return nil, false, nil
		}
		out, err := validateBackoffMap(map[string]any(v))
		if err != nil {
			return nil, false, err
		}
		return out, true, nil
	default:
		return value, true, nil
	}
}

func validateBackoffMap(m map[string]any) (map[string]any, error) {
	if rawType, ok := m["type"].(string); !ok || strings.TrimSpace(rawType) == "" {
		return nil, fmt.Errorf("backoff.type must be a non-empty string")
	}
	rawJitter, hasJitter := m["jitter"]
	if !hasJitter || rawJitter == nil {
		return m, nil
	}
	jitter, err := parseBackoffJitter(rawJitter)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	out["jitter"] = jitter
	return out, nil
}

func parseBackoffJitter(value any) (float64, error) {
	var j float64
	switch v := value.(type) {
	case float64:
		j = v
	case float32:
		j = float64(v)
	case int:
		j = float64(v)
	case int8:
		j = float64(v)
	case int16:
		j = float64(v)
	case int32:
		j = float64(v)
	case int64:
		j = float64(v)
	case uint:
		j = float64(v)
	case uint8:
		j = float64(v)
	case uint16:
		j = float64(v)
	case uint32:
		j = float64(v)
	case uint64:
		j = float64(v)
	case json.Number:
		parsed, err := v.Float64()
		if err != nil {
			return 0, fmt.Errorf("backoff.jitter must be a finite number between 0 and 1")
		}
		j = parsed
	default:
		return 0, fmt.Errorf("backoff.jitter must be a finite number between 0 and 1")
	}
	if math.IsNaN(j) || math.IsInf(j, 0) || j < 0 || j > 1 {
		return 0, fmt.Errorf("backoff.jitter must be a finite number between 0 and 1")
	}
	if j == 0 {
		j = 0 // normalize -0.0
	}
	return j, nil
}

func customBackoffType(raw map[string]any) (string, bool) {
	if raw == nil {
		return "", false
	}
	return customBackoffTypeFromValue(raw["backoffConfig"])
}

func customBackoffTypeFromValue(value any) (string, bool) {
	var cfg map[string]any
	switch v := value.(type) {
	case map[string]any:
		cfg = v
	case JobOptions:
		cfg = map[string]any(v)
	default:
		return "", false
	}
	if cfg == nil {
		return "", false
	}
	backoffType, ok := cfg["type"].(string)
	if !ok || strings.TrimSpace(backoffType) == "" || backoffType == "fixed" || backoffType == "exponential" {
		return "", false
	}
	return backoffType, true
}

func asIntDefault(value any, fallback int) int {
	if value == nil {
		return fallback
	}
	switch v := value.(type) {
	case int64:
		return int(v)
	case uint64:
		return int(v)
	case float64:
		return int(v)
	case int:
		return v
	case int8:
		return int(v)
	case int16:
		return int(v)
	case int32:
		return int(v)
	case uint8:
		return int(v)
	case uint16:
		return int(v)
	case uint32:
		return int(v)
	case float32:
		return int(v)
	default:
		return fallback
	}
}

func evalBackoffStrategy(
	strategy BackoffStrategy,
	attemptsMade int,
	backoffType string,
	procErr error,
	job *Job,
) (delay int, strategyErr error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recErr, ok := recovered.(error); ok {
				strategyErr = fmt.Errorf("backoffStrategy panicked: %w", recErr)
			} else {
				strategyErr = fmt.Errorf("backoffStrategy panicked: %v", recovered)
			}
		}
	}()
	delay = strategy(attemptsMade, backoffType, procErr, job)
	if delay < -1 {
		return 0, fmt.Errorf("backoffStrategy must return a non-negative integer or -1 (got %d)", delay)
	}
	return delay, nil
}
