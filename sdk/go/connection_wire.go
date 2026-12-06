package bunqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// jsUndefined is an intermediate decoder target for msgpackr ext id 0.
// normalizeIncoming replaces it recursively with nil before data is exposed.
type jsUndefined struct{}

func init() {
	msgpack.RegisterExtDecoder(0, jsUndefined{}, func(d *msgpack.Decoder, _ reflect.Value, extLen int) error {
		if extLen < 0 {
			return fmt.Errorf("invalid ext length: %d", extLen)
		}
		_, err := io.CopyN(io.Discard, d.Buffered(), int64(extLen))
		return err
	})
}

const readChunkSize = 64 * 1024

func isChanClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (c *Connection) isCallStoppedLocked() bool {
	return isChanClosed(c.stopCh) || isChanClosed(c.callStopCh)
}

func (c *Connection) isCallStopped() bool {
	c.ioMu.Lock()
	stopped := c.isCallStoppedLocked()
	c.ioMu.Unlock()
	return stopped
}

// interrupt unblocks any in-flight dial or read/write on this connection
// without waiting for c.mu. Used by Worker.Stop/Close to cut long-poll waits.
func (c *Connection) interrupt() {
	c.ioMu.Lock()
	c.interrupted.Store(true)
	cancel := c.cancelDial
	conn := c.activeConn
	c.ioMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.SetReadDeadline(time.Now())
		_ = conn.Close()
	}
}

// interruptIfStopped interrupts an in-flight dial/read only if the connection
// or its currently executing call has a closed stop channel.
func (c *Connection) interruptIfStopped() {
	c.ioMu.Lock()
	if !c.isCallStoppedLocked() {
		c.ioMu.Unlock()
		return
	}
	c.interrupted.Store(true)
	cancel := c.cancelDial
	conn := c.activeConn
	c.ioMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.SetReadDeadline(time.Now())
		_ = conn.Close()
	}
}

// encodeFrame uses compact ints in addition to the recursive jsSafe guard.
func encodeFrame(value any) ([]byte, error) {
	safe, err := jsSafe(value)
	if err != nil {
		return nil, &ConnectionError{Message: "encode failed: " + err.Error()}
	}
	var buf bytes.Buffer
	encoder := msgpack.NewEncoder(&buf)
	encoder.UseCompactInts(true)
	if err := encoder.Encode(safe); err != nil {
		return nil, &ConnectionError{Message: "encode failed: " + err.Error()}
	}
	return buf.Bytes(), nil
}

func (c *Connection) roundTripLocked(command map[string]any, timeout time.Duration) (map[string]any, error) {
	c.ioMu.Lock()
	stopped := c.isCallStoppedLocked()
	if !stopped {
		c.interrupted.Store(false)
	}
	c.ioMu.Unlock()
	if stopped {
		return nil, &ConnectionError{Message: "connection stopped"}
	}
	frame, err := encodeFrame(command)
	if err != nil {
		return nil, err
	}
	if len(frame) > MaxFrameSize {
		return nil, &CommandError{Message: "frame exceeds the 64MB protocol limit"}
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(frame)))
	deadline := time.Now().Add(timeout)
	_ = c.conn.SetWriteDeadline(deadline)
	buffers := net.Buffers{header[:], frame}
	if _, err := buffers.WriteTo(c.conn); err != nil {
		c.closeLocked()
		return nil, c.classifyIOErrorLocked(err, "socket write failed: ")
	}
	expected := asString(command["reqId"])
	for {
		response, err := c.readFrameLocked(deadline)
		if err != nil {
			return nil, err
		}
		if asString(response["type"]) == "event" {
			continue
		}
		reqID, present := response["reqId"]
		if !present || reqID == nil {
			if !asBool(response["ok"]) {
				return response, nil
			}
			c.closeLocked()
			return nil, &ConnectionError{Message: fmt.Sprintf("desynced response stream: missing reqId for %q", expected)}
		}
		gotReqID, isStr := reqID.(string)
		if !isStr || gotReqID != expected {
			c.closeLocked()
			return nil, &ConnectionError{Message: fmt.Sprintf("desynced response stream: got reqId %v, want %q", reqID, expected)}
		}
		return response, nil
	}
}

func (c *Connection) readFrameLocked(deadline time.Time) (map[string]any, error) {
	header, err := c.readExactlyLocked(4, deadline)
	if err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header)
	if length > MaxFrameSize {
		c.closeLocked()
		return nil, &ConnectionError{Message: fmt.Sprintf("oversized frame from server (%d bytes)", length)}
	}
	body, err := c.readExactlyLocked(int(length), deadline)
	if err != nil {
		return nil, err
	}
	if err := validateMsgpackFrame(body); err != nil {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: " + err.Error()}
	}
	var decoded map[string]any
	if err := msgpack.Unmarshal(body, &decoded); err != nil {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: " + err.Error()}
	}
	if decoded == nil {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: nil response map"}
	}
	return normalizeIncoming(decoded).(map[string]any), nil
}

func (c *Connection) readExactlyLocked(length int, deadline time.Time) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	_ = c.conn.SetReadDeadline(deadline)
	buffer := make([]byte, 0, min(length, readChunkSize))
	for len(buffer) < length {
		if len(buffer) == cap(buffer) {
			nextCap := min(length, cap(buffer)*2)
			grown := make([]byte, len(buffer), nextCap)
			copy(grown, buffer)
			buffer = grown
		}
		target := min(length, cap(buffer))
		n, err := c.conn.Read(buffer[len(buffer):target])
		if n > 0 {
			buffer = buffer[:len(buffer)+n]
		}
		if err != nil {
			if len(buffer) == length && errors.Is(err, io.EOF) {
				break
			}
			c.closeLocked()
			return nil, c.classifyIOErrorLocked(err, "connection closed by server: ")
		}
	}
	return buffer, nil
}

func (c *Connection) classifyIOErrorLocked(err error, prefix string) error {
	if c.interrupted.Load() || c.isCallStopped() {
		return &ConnectionError{Message: "connection interrupted"}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		timeoutErr := &CommandTimeoutError{Message: "command timed out (socket torn down, will reconnect)"}
		c.queueEventLocked("timeout", "", 0, timeoutErr)
		return timeoutErr
	}
	return &ConnectionError{Message: prefix + err.Error()}
}

func normalizeIncoming(value any) any {
	switch item := value.(type) {
	case jsUndefined:
		return nil
	case map[string]any:
		for key, nested := range item {
			item[key] = normalizeIncoming(nested)
		}
		return item
	case []any:
		for index, nested := range item {
			item[index] = normalizeIncoming(nested)
		}
		return item
	default:
		return value
	}
}
