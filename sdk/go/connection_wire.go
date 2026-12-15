package bunqueue

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

const (
	readChunkSize  = 64 * 1024
	readBufferSize = 32 * 1024
)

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
	pe, err := encodeFrameToPool(command)
	if err != nil {
		return nil, err
	}
	frame := pe.buf.Bytes()
	if len(frame) > MaxFrameSize {
		releaseFrameEncoder(pe)
		return nil, &CommandError{Message: "frame exceeds the 64MB protocol limit"}
	}
	binary.BigEndian.PutUint32(c.writeHdr[:], uint32(len(frame)))
	deadline := time.Now().Add(timeout)
	_ = c.conn.SetWriteDeadline(deadline)
	buffers := net.Buffers{c.writeHdr[:], frame}
	_, writeErr := buffers.WriteTo(c.conn)
	releaseFrameEncoder(pe)
	if writeErr != nil {
		c.closeLocked()
		return nil, c.classifyIOErrorLocked(writeErr, "socket write failed: ")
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

func (c *Connection) readerLocked() *bufio.Reader {
	if c.reader == nil {
		c.reader = bufio.NewReaderSize(c.conn, readBufferSize)
		c.readerConn = c.conn
	} else if c.readerConn != c.conn {
		c.reader.Reset(c.conn)
		c.readerConn = c.conn
	}
	return c.reader
}

func (c *Connection) readRawFrameLocked(deadline time.Time) ([]byte, error) {
	_ = c.conn.SetReadDeadline(deadline)
	reader := c.readerLocked()
	if _, err := io.ReadFull(reader, c.readHdr[:]); err != nil {
		c.closeLocked()
		return nil, c.classifyIOErrorLocked(err, "connection closed by server: ")
	}
	length := binary.BigEndian.Uint32(c.readHdr[:])
	if length > MaxFrameSize {
		c.closeLocked()
		return nil, &ConnectionError{Message: fmt.Sprintf("oversized frame from server (%d bytes)", length)}
	}
	body, err := c.readExactlyLocked(reader, int(length))
	if err != nil {
		return nil, err
	}
	if err := validateMsgpackFrame(body); err != nil {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: " + err.Error()}
	}
	first := body[0]
	if first == 0xc0 {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: nil response map"}
	}
	if !((first >= 0x80 && first <= 0x8f) || first == 0xde || first == 0xdf) {
		c.closeLocked()
		return nil, &ConnectionError{Message: "malformed response frame: expected response map"}
	}
	return body, nil
}

func (c *Connection) readFrameLocked(deadline time.Time) (map[string]any, error) {
	body, err := c.readRawFrameLocked(deadline)
	if err != nil {
		return nil, err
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

func (c *Connection) readExactlyLocked(reader io.Reader, length int) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	if length <= readChunkSize {
		if cap(c.readBuf) < length {
			nextCap := max(length, min(readChunkSize, max(cap(c.readBuf)*2, 4096)))
			c.readBuf = make([]byte, nextCap)
		}
		buf := c.readBuf[:length]
		if _, err := io.ReadFull(reader, buf); err != nil {
			c.closeLocked()
			return nil, c.classifyIOErrorLocked(err, "connection closed by server: ")
		}
		return buf, nil
	}
	buffer := make([]byte, 0, readChunkSize)
	for len(buffer) < length {
		if len(buffer) == cap(buffer) {
			nextCap := min(length, cap(buffer)*2)
			grown := make([]byte, len(buffer), nextCap)
			copy(grown, buffer)
			buffer = grown
		}
		target := min(length, cap(buffer))
		n, err := reader.Read(buffer[len(buffer):target])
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
