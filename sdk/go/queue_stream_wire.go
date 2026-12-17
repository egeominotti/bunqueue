package bunqueue

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

func parseJobStreamResult(payload map[string]any) *JobStreamResult {
	rawChunks := asSlice(payload["chunks"])
	chunks := make([]JobStreamChunk, 0, len(rawChunks))
	for _, item := range rawChunks {
		m := asMap(item)
		chunks = append(chunks, JobStreamChunk{
			Seq:       asInt(m["seq"]),
			Event:     asString(m["event"]),
			Data:      m["data"],
			Timestamp: asInt64(m["timestamp"]),
		})
	}
	return &JobStreamResult{
		Chunks:    chunks,
		Closed:    asBool(payload["closed"]),
		State:     asString(payload["state"]),
		Result:    payload["result"],
		Error:     asString(payload["error"]),
		Truncated: asBool(payload["truncated"]),
	}
}

func subscribeJobStream(
	ctx context.Context,
	conn net.Conn,
	cancelMu *sync.Mutex,
	canceled *bool,
	jobID string,
	afterSeq int,
	timeout time.Duration,
) ([]map[string]any, error) {
	deadline := time.Now().Add(timeout)
	cmd := map[string]any{
		"cmd":      "SubscribeJobStream",
		"id":       jobID,
		"afterSeq": afterSeq,
		"reqId":    streamSubReqID,
	}
	if err := writeStreamFrame(conn, cmd, deadline); err != nil {
		return nil, err
	}
	var pending []map[string]any
	const maxPreAckBufferedFrames = 4096
	for {
		frame, err := readStreamFrame(ctx, conn, cancelMu, canceled, deadline)
		if err != nil {
			return nil, err
		}
		frameType := asString(frame["type"])
		if frameType == "event" {
			continue
		}
		if frameType == "stream" || frameType == "streamEnd" {
			if len(pending) >= maxPreAckBufferedFrames {
				return nil, &ConnectionError{Message: "job stream pre-ACK buffer overflow"}
			}
			pending = append(pending, frame)
			continue
		}
		reqID, present := frame["reqId"]
		if !present || reqID == nil {
			if !asBool(frame["ok"]) {
				return nil, commandErrorFromFrame(frame)
			}
			return nil, &ConnectionError{Message: "desynced response stream: missing reqId for SubscribeJobStream"}
		}
		gotReqID, isStr := reqID.(string)
		if !isStr || gotReqID != streamSubReqID {
			return nil, &ConnectionError{Message: fmt.Sprintf("desynced response stream: got reqId %v, want %q", reqID, streamSubReqID)}
		}
		if !asBool(frame["ok"]) {
			return nil, commandErrorFromFrame(frame)
		}
		return pending, nil
	}
}

func bestEffortUnsubscribe(conn net.Conn, jobID string) {
	deadline := time.Now().Add(streamUnsubTimeout)
	cmd := map[string]any{
		"cmd":   "UnsubscribeJobStream",
		"id":    jobID,
		"reqId": streamUnsubReqID,
	}
	if err := writeStreamFrame(conn, cmd, deadline); err != nil {
		return
	}
	var mu sync.Mutex
	canceled := false
	for {
		frame, err := readStreamFrame(context.Background(), conn, &mu, &canceled, deadline)
		if err != nil {
			return
		}
		if asString(frame["reqId"]) == streamUnsubReqID {
			return
		}
	}
}

func writeStreamFrame(conn net.Conn, command map[string]any, deadline time.Time) error {
	frame, err := encodeFrame(command)
	if err != nil {
		return err
	}
	if len(frame) > MaxFrameSize {
		return &CommandError{Message: "frame exceeds the 64MB protocol limit"}
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(frame)))
	_ = conn.SetWriteDeadline(deadline)
	buffers := net.Buffers{header[:], frame}
	if _, err := buffers.WriteTo(conn); err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return &CommandTimeoutError{Message: "command timed out (socket torn down, will reconnect)"}
		}
		return &ConnectionError{Message: "socket write failed: " + err.Error()}
	}
	return nil
}

func readStreamFrame(
	ctx context.Context,
	conn net.Conn,
	cancelMu *sync.Mutex,
	canceled *bool,
	deadline time.Time,
) (map[string]any, error) {
	header, err := readStreamExactly(ctx, conn, cancelMu, canceled, 4, deadline)
	if err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header)
	if length > MaxFrameSize {
		return nil, &ConnectionError{Message: fmt.Sprintf("oversized frame from server (%d bytes)", length)}
	}
	body, err := readStreamExactly(ctx, conn, cancelMu, canceled, int(length), deadline)
	if err != nil {
		return nil, err
	}
	if err := validateMsgpackFrame(body); err != nil {
		return nil, &ConnectionError{Message: "malformed response frame: " + err.Error()}
	}
	var decoded map[string]any
	if err := msgpack.Unmarshal(body, &decoded); err != nil {
		return nil, &ConnectionError{Message: "malformed response frame: " + err.Error()}
	}
	if decoded == nil {
		return nil, &ConnectionError{Message: "malformed response frame: nil response map"}
	}
	return normalizeIncoming(decoded).(map[string]any), nil
}

func readStreamExactly(
	ctx context.Context,
	conn net.Conn,
	cancelMu *sync.Mutex,
	canceled *bool,
	length int,
	deadline time.Time,
) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	cancelMu.Lock()
	if *canceled {
		cancelMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, context.Canceled
	}
	_ = conn.SetReadDeadline(deadline)
	cancelMu.Unlock()

	buffer := make([]byte, 0, min(length, readChunkSize))
	for len(buffer) < length {
		if len(buffer) == cap(buffer) {
			nextCap := min(length, cap(buffer)*2)
			grown := make([]byte, len(buffer), nextCap)
			copy(grown, buffer)
			buffer = grown
		}
		target := min(length, cap(buffer))
		n, err := conn.Read(buffer[len(buffer):target])
		if n > 0 {
			buffer = buffer[:len(buffer)+n]
		}
		if err != nil {
			if len(buffer) == length && errors.Is(err, io.EOF) {
				break
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			var netErr net.Error
			if !deadline.IsZero() && errors.As(err, &netErr) && netErr.Timeout() {
				return nil, &CommandTimeoutError{Message: "command timed out (socket torn down, will reconnect)"}
			}
			return nil, &ConnectionError{Message: "connection closed by server: " + err.Error()}
		}
	}
	return buffer, nil
}

func commandErrorFromFrame(frame map[string]any) error {
	message := asString(frame["error"])
	if message == "" {
		message = "unknown server error"
	}
	return &CommandError{Message: message}
}
