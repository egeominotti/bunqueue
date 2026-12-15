package bunqueue

import (
	"encoding/binary"
	"fmt"
	"net"
	"strconv"
	"time"
)

// frameEnvelope captures the standard top-level response fields parsed from a
// MessagePack reply map without allocating an untyped map[string]any.
type frameEnvelope struct {
	ok          bool
	errorMsg    string
	isEvent     bool
	hasReqID    bool
	reqIDNil    bool
	reqIDIsStr  bool
	reqID       string
	reqIDAnyVal any
}

// callTypedWithGen executes an internally-owned command map using the exact
// same connection lifecycle, framing, reqId correlation, error classification,
// and out-of-lock telemetry as callTimeoutWithGen, decoding the validated
// response frame directly into caller-owned typed state via decode.
//
// Caller must exclusively own command (reqId is attached in place under c.mu).
// decode runs under c.mu over a frame buffer that may be reused on the next
// read: it must copy any retained []byte values and reset its output struct
// at the start of each invocation (in case {type:"event"} frames are skipped).
func (c *Connection) callTypedWithGen(
	command map[string]any,
	timeout time.Duration,
	stopCh <-chan struct{},
	decode func(body []byte, expectedReqID string) (frameEnvelope, error),
) (int, error) {
	if command == nil {
		return -1, &CommandError{Message: "command must not be nil"}
	}
	if timeout <= 0 {
		timeout = c.opts.CommandTimeout
	}
	started := time.Now()
	name := commandName(command)
	gen, events, err := c.execCallTypedLocked(command, name, started, timeout, stopCh, decode)
	c.deliverEvents(events)
	return gen, err
}

func (c *Connection) execCallTypedLocked(
	command map[string]any,
	name string,
	started time.Time,
	timeout time.Duration,
	stopCh <-chan struct{},
	decode func(body []byte, expectedReqID string) (frameEnvelope, error),
) (int, []TelemetryEvent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ioMu.Lock()
	c.callStopCh = stopCh
	c.ioMu.Unlock()
	defer func() {
		c.ioMu.Lock()
		c.callStopCh = nil
		c.ioMu.Unlock()
	}()

	if err := c.ensureConnectedLocked(); err != nil {
		c.queueEventLocked("command", name, time.Since(started), err)
		c.queueEventLocked("error", name, time.Since(started), err)
		return -1, c.takeEventsLocked(), err
	}
	c.reqCounter++
	expected := "go-" + strconv.Itoa(c.reqCounter)
	command["reqId"] = expected

	env, err := c.roundTripTypedLocked(command, expected, timeout, decode)
	if err != nil {
		c.queueEventLocked("command", name, time.Since(started), err)
		c.queueEventLocked("error", name, time.Since(started), err)
		return -1, c.takeEventsLocked(), err
	}
	if !env.ok {
		message := env.errorMsg
		if message == "" {
			message = "unknown server error"
		}
		commandErr := &CommandError{Message: message}
		c.queueEventLocked("command", name, time.Since(started), commandErr)
		c.queueEventLocked("error", name, time.Since(started), commandErr)
		return -1, c.takeEventsLocked(), commandErr
	}
	gen := int(c.generation.Load())
	c.queueEventLocked("command", name, time.Since(started), nil)
	return gen, c.takeEventsLocked(), nil
}

func (c *Connection) roundTripTypedLocked(
	command map[string]any,
	expected string,
	timeout time.Duration,
	decode func(body []byte, expectedReqID string) (frameEnvelope, error),
) (frameEnvelope, error) {
	c.ioMu.Lock()
	stopped := c.isCallStoppedLocked()
	if !stopped {
		c.interrupted.Store(false)
	}
	c.ioMu.Unlock()
	if stopped {
		return frameEnvelope{}, &ConnectionError{Message: "connection stopped"}
	}
	pe, err := encodeFrameToPool(command)
	if err != nil {
		return frameEnvelope{}, err
	}
	frame := pe.buf.Bytes()
	if len(frame) > MaxFrameSize {
		releaseFrameEncoder(pe)
		return frameEnvelope{}, &CommandError{Message: "frame exceeds the 64MB protocol limit"}
	}
	binary.BigEndian.PutUint32(c.writeHdr[:], uint32(len(frame)))
	deadline := time.Now().Add(timeout)
	_ = c.conn.SetWriteDeadline(deadline)
	buffers := net.Buffers{c.writeHdr[:], frame}
	_, writeErr := buffers.WriteTo(c.conn)
	releaseFrameEncoder(pe)
	if writeErr != nil {
		c.closeLocked()
		return frameEnvelope{}, c.classifyIOErrorLocked(writeErr, "socket write failed: ")
	}
	for {
		body, err := c.readRawFrameLocked(deadline)
		if err != nil {
			return frameEnvelope{}, err
		}
		env, err := decode(body, expected)
		if err != nil {
			c.closeLocked()
			return frameEnvelope{}, &ConnectionError{Message: "malformed response frame: " + err.Error()}
		}
		if env.isEvent {
			continue
		}
		if !env.hasReqID || env.reqIDNil {
			if !env.ok {
				return env, nil
			}
			c.closeLocked()
			return frameEnvelope{}, &ConnectionError{Message: fmt.Sprintf("desynced response stream: missing reqId for %q", expected)}
		}
		if !env.reqIDIsStr || env.reqID != expected {
			c.closeLocked()
			got := env.reqIDAnyVal
			if env.reqIDIsStr {
				got = env.reqID
			}
			return frameEnvelope{}, &ConnectionError{Message: fmt.Sprintf("desynced response stream: got reqId %v, want %q", got, expected)}
		}
		return env, nil
	}
}

func (r *mpReader) decodeEnvelopeField(env *frameEnvelope, key []byte, expectedReqID string) (bool, error) {
	switch string(key) {
	case "ok":
		b, ok, err := r.readBool()
		if err != nil {
			return true, err
		}
		if ok {
			env.ok = b
			return true, nil
		}
		env.ok = false
		return true, r.skipValue()
	case "error":
		s, ok, err := r.readString()
		if err != nil {
			return true, err
		}
		if ok {
			env.errorMsg = s
			return true, nil
		}
		env.errorMsg = ""
		return true, r.skipValue()
	case "type":
		b, ok, err := r.readStrBytes()
		if err != nil {
			return true, err
		}
		if ok {
			env.isEvent = string(b) == "event"
			return true, nil
		}
		env.isEvent = false
		return true, r.skipValue()
	case "reqId":
		env.hasReqID = true
		if isNil, err := r.consumeNilOrExt0(); err != nil {
			return true, err
		} else if isNil {
			env.reqIDNil = true
			env.reqIDIsStr = false
			env.reqID, env.reqIDAnyVal = "", nil
			return true, nil
		}
		if b, ok, err := r.readStrBytes(); err != nil {
			return true, err
		} else if ok {
			env.reqIDNil = false
			env.reqIDIsStr = true
			env.reqIDAnyVal = nil
			if expectedReqID != "" && string(b) == expectedReqID {
				env.reqID = expectedReqID
			} else {
				env.reqID = string(b)
			}
			return true, nil
		}
		val, err := r.readAny()
		if err != nil {
			return true, err
		}
		env.reqIDNil, env.reqIDIsStr = false, false
		env.reqID, env.reqIDAnyVal = "", val
		return true, nil
	}
	return false, nil
}
