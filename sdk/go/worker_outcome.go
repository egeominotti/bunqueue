package bunqueue

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"
	"unicode/utf8"
)

const terminalMaxRetries = 5

var terminalRetryBackoff = []time.Duration{
	50 * time.Millisecond,
	100 * time.Millisecond,
	200 * time.Millisecond,
	400 * time.Millisecond,
	500 * time.Millisecond,
}

var transientBrokerMessages = []string{
	"postgresql operation queue is saturated",
	"postgresql queue manager is shutting down",
	"internal server error",
	"storage unavailable",
	"rate limit exceeded",
	"write lock acquisition timed out",
}

// isTransientTerminalError reports whether an ACK/FAIL failure should be
// retried. Permanent CommandErrors (invalid token, not found, auth) fail fast.
func isTransientTerminalError(err error) bool {
	if err == nil {
		return false
	}
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return true
	}
	var timeoutErr *CommandTimeoutError
	if errors.As(err, &timeoutErr) {
		return true
	}
	var cmdErr *CommandError
	if errors.As(err, &cmdErr) {
		lower := strings.ToLower(cmdErr.Message)
		for _, needle := range transientBrokerMessages {
			if strings.Contains(lower, needle) {
				return true
			}
		}
	}
	return false
}

func (w *Worker) callTerminalWithRetry(command map[string]any) (map[string]any, error) {
	var lastErr error
	for attempt := 0; attempt <= terminalMaxRetries; attempt++ {
		response, err := w.commandConnection.Call(command)
		if err == nil {
			return response, nil
		}
		lastErr = err
		if attempt == terminalMaxRetries || !isTransientTerminalError(err) {
			return nil, err
		}
		delay := jitteredDuration(terminalRetryBackoff[min(attempt, len(terminalRetryBackoff)-1)])
		time.Sleep(delay)
	}
	return nil, lastErr
}

// terminalOutcomeApplied distinguishes a normal ACK/FAIL from an authoritative
// no-op after the broker has already finalized the exact lease generation.
func terminalOutcomeApplied(response map[string]any) (bool, error) {
	data, exists := response["data"]
	if !exists || data == nil {
		return true, nil
	}
	payload, ok := data.(map[string]any)
	if !ok {
		return false, fmt.Errorf("invalid terminal outcome response data")
	}
	applied, hasApplied := payload["applied"].(bool)
	if hasApplied && !applied && asString(payload["reason"]) == "already-finalized" {
		return false, nil
	}
	return false, fmt.Errorf("invalid terminal outcome response data")
}

func (w *Worker) callAckBatchWithRetry(command map[string]any) (map[string]any, error) {
	var lastErr error
	for attempt := 0; attempt <= terminalMaxRetries; attempt++ {
		response, err := w.commandConnection.Call(command)
		if err == nil {
			return response, nil
		}
		lastErr = err
		if attempt == terminalMaxRetries || isBatchEncodeError(err) || !isTransientTerminalError(err) {
			return nil, err
		}
		delay := jitteredDuration(terminalRetryBackoff[min(attempt, len(terminalRetryBackoff)-1)])
		time.Sleep(delay)
	}
	return nil, lastErr
}

func isBatchEncodeError(err error) bool {
	var connErr *ConnectionError
	if errors.As(err, &connErr) && strings.HasPrefix(connErr.Message, "encode failed:") {
		return true
	}
	var cmdErr *CommandError
	if errors.As(err, &cmdErr) {
		lower := strings.ToLower(cmdErr.Message)
		return strings.Contains(lower, "frame exceeds") && strings.Contains(lower, "protocol limit")
	}
	return false
}

func isItemPermanentAckError(err error) bool {
	var cmdErr *CommandError
	if !errors.As(err, &cmdErr) {
		return false
	}
	lower := strings.ToLower(cmdErr.Message)
	for _, needle := range []string{
		"job not found",
		"lock token required",
		"invalid lock token",
		"invalid or expired lock token",
		"job is not active",
		"not in processing state",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func ackBatchIgnoredSet(response map[string]any, batch []pendingAck) ([]bool, error) {
	ignored := make([]bool, len(batch))
	data, exists := response["data"]
	if !exists || data == nil {
		return ignored, nil
	}
	payload, ok := data.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid ACKB outcome response data")
	}
	if len(payload) == 0 {
		return ignored, nil
	}
	for key := range payload {
		if key != "ignoredIndices" && key != "ignoredIds" {
			return nil, fmt.Errorf("invalid ACKB outcome response data")
		}
	}
	rawIndices, hasIndices := payload["ignoredIndices"]
	rawIDs, hasIDs := payload["ignoredIds"]
	if hasIndices && rawIndices != nil {
		indices, ok := rawIndices.([]any)
		if !ok {
			return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
		}
		var ids []any
		checkIDs := hasIDs && rawIDs != nil
		if checkIDs {
			ids, ok = rawIDs.([]any)
			if !ok || len(ids) != len(indices) {
				return nil, fmt.Errorf("invalid ACKB ignoredIds response")
			}
		}
		for k, rawIdx := range indices {
			idx, validIdx := asExactIndex(rawIdx)
			if !validIdx || idx < 0 || idx >= len(batch) || ignored[idx] {
				return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
			}
			if checkIDs {
				idStr, ok := ids[k].(string)
				if !ok || batch[idx].id != idStr {
					return nil, fmt.Errorf("mismatched ACKB ignored evidence")
				}
			}
			ignored[idx] = true
		}
		return ignored, nil
	}
	if hasIDs && rawIDs != nil {
		ids, ok := rawIDs.([]any)
		if !ok {
			return nil, fmt.Errorf("invalid ACKB ignoredIds response")
		}
		seen := make(map[string]bool, len(ids))
		for _, rawID := range ids {
			idStr, ok := rawID.(string)
			if !ok || seen[idStr] {
				return nil, fmt.Errorf("invalid ACKB ignoredIds response")
			}
			seen[idStr] = true
			matchIdx := -1
			for i, item := range batch {
				if item.id == idStr {
					if matchIdx >= 0 {
						return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
					}
					matchIdx = i
				}
			}
			if matchIdx < 0 {
				return nil, fmt.Errorf("mismatched ACKB ignored evidence")
			}
			ignored[matchIdx] = true
		}
		return ignored, nil
	}
	return nil, fmt.Errorf("invalid ACKB outcome response data")
}

func asExactIndex(value any) (int, bool) {
	switch v := value.(type) {
	case int:
		return v, true
	case int8:
		return int(v), true
	case int16:
		return int(v), true
	case int32:
		return int(v), true
	case int64:
		return int(v), v == int64(int(v))
	case uint:
		return int(v), v <= uint(maxBatchCommandItems)
	case uint8:
		return int(v), true
	case uint16:
		return int(v), true
	case uint32:
		return int(v), true
	case uint64:
		return int(v), v <= uint64(maxBatchCommandItems)
	case float32:
		f := float64(v)
		return int(f), f >= 0 && f <= float64(maxBatchCommandItems) && f == float64(int(f))
	case float64:
		return int(v), v >= 0 && v <= float64(maxBatchCommandItems) && v == float64(int(v))
	default:
		return -1, false
	}
}

// jitteredDuration applies bounded +/-20% jitter to spread reconnect and retry storms.
func jitteredDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	out := time.Duration(float64(d) * (0.8 + rand.Float64()*0.4))
	if out <= 0 {
		return 1
	}
	return out
}

// defaultWorkerID builds a worker ID capped at 256 UTF-8 bytes by truncating the hostname.
func defaultWorkerID(hostname string, pid int, suffix uint32) string {
	const maxWorkerIDBytes = 256
	tail := fmt.Sprintf("-%d-%08x", pid, suffix)
	maxHost := maxWorkerIDBytes - len("go-") - len(tail)
	if maxHost < 0 {
		maxHost = 0
	}
	if len(hostname) > maxHost {
		hostname = hostname[:maxHost]
		for len(hostname) > 0 && !utf8.ValidString(hostname) {
			hostname = hostname[:len(hostname)-1]
		}
	}
	return "go-" + hostname + tail
}
