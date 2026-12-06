package bunqueue

import (
	"errors"
	"fmt"
	"strings"
	"time"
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
		delay := terminalRetryBackoff[min(attempt, len(terminalRetryBackoff)-1)]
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
