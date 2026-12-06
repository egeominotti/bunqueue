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
