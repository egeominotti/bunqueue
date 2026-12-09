package bunqueue

import (
	"fmt"
	"strings"
)

const maxWorkerNameLength = 256

// normalizeWorkerName validates and trims WorkerOptions.Name.
// An empty string leaves the worker unnamed (falling back to WorkerID and
// omitting workerName on PULLB). Non-empty input must remain non-empty after
// trimming, contain no NUL rune, and fit within 256 UTF-16 code units.
func normalizeWorkerName(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) || utf16Len(trimmed) > maxWorkerNameLength {
		return "", fmt.Errorf("bunqueue: worker name must be a non-empty string (max 256 chars)")
	}
	return trimmed, nil
}

// Name returns the worker's effective name (the trimmed custom Name when set,
// or the generated WorkerID when unnamed).
func (w *Worker) Name() string {
	if w == nil {
		return ""
	}
	return w.name
}
