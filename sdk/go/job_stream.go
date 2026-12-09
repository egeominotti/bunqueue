package bunqueue

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	defaultStreamEvent    = "chunk"
	maxStreamEventLength  = 64
	maxStreamChunkBytes   = 64 * 1024
	maxStreamChunksPerJob = 1_024
	maxStreamJobIDLength  = 256
)

var errStreamChunkTooLarge = errors.New("stream chunk too large")

// JobStreamReceipt is the broker acknowledgement returned by Job.Stream.
type JobStreamReceipt struct {
	Seq       int    `json:"seq"`
	Event     string `json:"event"`
	Timestamp int64  `json:"timestamp"`
}

// JobStreamChunk is a single streamed chunk returned by Queue.GetJobStream.
type JobStreamChunk struct {
	Seq       int    `json:"seq"`
	Event     string `json:"event"`
	Data      any    `json:"data"`
	Timestamp int64  `json:"timestamp"`
}

// JobStreamResult is a snapshot of a job's stream buffer returned by Queue.GetJobStream.
type JobStreamResult struct {
	Chunks    []JobStreamChunk `json:"chunks"`
	Closed    bool             `json:"closed"`
	State     string           `json:"state,omitempty"`
	Result    any              `json:"result,omitempty"`
	Error     string           `json:"error,omitempty"`
	Truncated bool             `json:"truncated"`
}

// GetJobStreamOptions configures Queue.GetJobStream replay bounds.
type GetJobStreamOptions struct {
	AfterSeq int
	Limit    int
}

// StreamJobOptions configures Queue.StreamJob live/replay subscription.
type StreamJobOptions struct {
	AfterSeq int
}

// JobStreamEvent is one item emitted by Queue.StreamJob.
// When Type is "chunk", Seq, Event, Data, and Timestamp are populated.
// When Type is "done", JobID, State, Result, Error, and Truncated are populated.
type JobStreamEvent struct {
	Type      string `json:"type"`
	Seq       int    `json:"seq,omitempty"`
	Event     string `json:"event,omitempty"`
	Data      any    `json:"data,omitempty"`
	Timestamp int64  `json:"timestamp,omitempty"`
	JobID     string `json:"jobId,omitempty"`
	State     string `json:"state,omitempty"`
	Result    any    `json:"result,omitempty"`
	Error     string `json:"error,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
}

func validateStreamJobID(jobID string) error {
	n := utf16Len(jobID)
	if n == 0 || n > maxStreamJobIDLength {
		return fmt.Errorf("job id must be 1..%d characters", maxStreamJobIDLength)
	}
	return nil
}

func normalizeStreamEvent(event ...string) (string, error) {
	if len(event) == 0 {
		return defaultStreamEvent, nil
	}
	if len(event) > 1 {
		return "", fmt.Errorf("at most one stream event name may be provided")
	}
	raw := event[0]
	if strings.ContainsAny(raw, "\r\n\x00") {
		return "", fmt.Errorf("stream event name cannot contain CR, LF, or NUL characters")
	}
	trimmed := strings.TrimSpace(raw)
	n := utf16Len(trimmed)
	if n == 0 || n > maxStreamEventLength {
		return "", fmt.Errorf("stream event name must be 1..%d characters", maxStreamEventLength)
	}
	if trimmed == "done" {
		return "", fmt.Errorf("stream event name %q is reserved", trimmed)
	}
	return trimmed, nil
}

type boundedJSONCounter struct {
	limit int
	n     int
	last  byte
}

func (w *boundedJSONCounter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.n += len(p)
	w.last = p[len(p)-1]
	if w.n > w.limit {
		return 0, errStreamChunkTooLarge
	}
	return len(p), nil
}

func validateStreamChunkData(data any) error {
	// Allow +1 byte for json.Encoder's trailing '\n' without allocating large buffers.
	counter := &boundedJSONCounter{limit: maxStreamChunkBytes + 1}
	enc := json.NewEncoder(counter)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(data); err != nil {
		if errors.Is(err, errStreamChunkTooLarge) {
			return fmt.Errorf("stream chunk data exceeds maximum %d bytes", maxStreamChunkBytes)
		}
		return fmt.Errorf("stream chunk data must be JSON-serializable: %w", err)
	}
	size := counter.n
	if size > 0 && counter.last == '\n' {
		size--
	}
	if size > maxStreamChunkBytes {
		return fmt.Errorf("stream chunk data (%d bytes) exceeds maximum %d bytes", size, maxStreamChunkBytes)
	}
	return nil
}

func validateStreamCursor(afterSeq, limit int) (int, int, error) {
	if afterSeq < 0 || int64(afterSeq) > maxSafeInt {
		return 0, 0, fmt.Errorf("afterSeq must be a non-negative safe integer")
	}
	if limit < 0 {
		return 0, 0, fmt.Errorf("limit must be a non-negative integer")
	}
	if limit > maxStreamChunksPerJob {
		limit = maxStreamChunksPerJob
	}
	return afterSeq, limit, nil
}

func asInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case uint64:
		return int64(v)
	case float64:
		return int64(v)
	case int:
		return int64(v)
	case int8:
		return int64(v)
	case int16:
		return int64(v)
	case int32:
		return int64(v)
	case uint:
		return int64(v)
	case uint8:
		return int64(v)
	case uint16:
		return int64(v)
	case uint32:
		return int64(v)
	case float32:
		return int64(v)
	default:
		return 0
	}
}

// Stream emits one incremental stream chunk for this active job.
// The optional event name defaults to "chunk" when omitted.
func (j *Job) Stream(data any, event ...string) (*JobStreamReceipt, error) {
	if j == nil || j.connection == nil {
		return nil, fmt.Errorf("stream: job has no connection")
	}
	id := j.ID()
	if err := validateStreamJobID(id); err != nil {
		return nil, err
	}
	eventName, err := normalizeStreamEvent(event...)
	if err != nil {
		return nil, err
	}
	if err := validateStreamChunkData(data); err != nil {
		return nil, err
	}
	// Preserve explicit nil data; never pass through compact().
	command := map[string]any{
		"cmd":   "StreamChunk",
		"id":    id,
		"data":  data,
		"event": eventName,
	}
	if j.Token != "" {
		command["token"] = j.Token
	}
	response, err := j.connection.Call(command)
	if err != nil {
		return nil, err
	}
	payload := asMap(response["data"])
	receiptEvent := asString(payload["event"])
	if receiptEvent == "" {
		receiptEvent = eventName
	}
	timestamp := asInt64(payload["timestamp"])
	if timestamp == 0 {
		timestamp = time.Now().UnixMilli()
	}
	return &JobStreamReceipt{
		Seq:       asInt(payload["seq"]),
		Event:     receiptEvent,
		Timestamp: timestamp,
	}, nil
}
