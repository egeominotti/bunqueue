package bunqueue

import (
	"bufio"
	"context"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// TLSOptions configures the client side of a TLS connection. Certificates
// are VERIFIED by default (issue #109 class); opting out requires an
// explicit InsecureSkipVerify.
type TLSOptions struct {
	CAFile             string
	ServerName         string
	InsecureSkipVerify bool
}

// Options configures a Connection (shared by Queue, Worker, FlowProducer).
type Options struct {
	Host           string
	Port           int
	Token          string
	TLS            *TLSOptions
	ConnectTimeout time.Duration // default 10s; zero or negative uses the default
	CommandTimeout time.Duration // default 30s; zero or negative uses the default
	OnEvent        TelemetryCallback
}

func (o Options) withDefaults() Options {
	if o.Host == "" {
		o.Host = "localhost"
	}
	if o.Port == 0 {
		o.Port = 6789
	}
	// A negative timeout puts every deadline in the past: each dial fails at
	// once, and each command times out and tears the socket down (one
	// reconnect per call). Treat it like zero, as the default.
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 10 * time.Second
	}
	if o.CommandTimeout <= 0 {
		o.CommandTimeout = 30 * time.Second
	}
	if o.TLS != nil {
		tlsCopy := *o.TLS
		o.TLS = &tlsCopy
	}
	return o
}

// Connection is a synchronous, mutex-serialized TCP connection: one frame
// out, one frame in. A read timeout tears the socket down (half-open guard)
// and the next call transparently reconnects and re-authenticates.
type Connection struct {
	opts          Options
	mu            sync.Mutex
	conn          net.Conn
	reader        *bufio.Reader
	readerConn    net.Conn
	readHdr       [4]byte
	readBuf       []byte
	writeHdr      [4]byte
	connected     atomic.Bool
	generation    atomic.Int64
	hasConnected  bool
	reqCounter    int
	pendingEvents []TelemetryEvent
	ioMu          sync.Mutex
	activeConn    net.Conn
	cancelDial    context.CancelFunc
	stopCh        <-chan struct{}
	callStopCh    <-chan struct{}
	interrupted   atomic.Bool
}

// NewConnection builds a lazy connection: the socket opens on the first call.
func NewConnection(opts Options) *Connection {
	c := &Connection{opts: opts.withDefaults()}
	c.generation.Store(-1)
	return c
}

// Generation increases on every successful (re)connect — used by Worker to
// re-register after a reconnect. Lock-free atomic read.
func (c *Connection) Generation() int {
	return int(c.generation.Load())
}

// IsConnected reports whether an authenticated socket is currently open.
// Lock-free atomic read.
func (c *Connection) IsConnected() bool {
	return c.connected.Load()
}

// EnsureConnected opens (and authenticates) the socket now.
func (c *Connection) EnsureConnected() error {
	c.mu.Lock()
	err := c.ensureConnectedLocked()
	events := c.takeEventsLocked()
	c.mu.Unlock()
	c.deliverEvents(events)
	return err
}

// Call sends a command and returns the decoded response map.
// It returns *CommandError when the server answers ok:false.
func (c *Connection) Call(command map[string]any) (map[string]any, error) {
	return c.CallTimeout(command, 0)
}

// CallTimeout is Call with a per-command response deadline (0 = default).
func (c *Connection) CallTimeout(command map[string]any, timeout time.Duration) (map[string]any, error) {
	response, _, err := c.callTimeoutWithGen(command, timeout, nil)
	return response, err
}

func (c *Connection) callTimeoutWithGen(
	command map[string]any,
	timeout time.Duration,
	stopCh <-chan struct{},
) (map[string]any, int, error) {
	if command == nil {
		return nil, -1, &CommandError{Message: "command must not be nil"}
	}
	if timeout <= 0 {
		timeout = c.opts.CommandTimeout
	}
	started := time.Now()
	cloned := make(map[string]any, len(command)+1)
	for key, value := range command {
		cloned[key] = value
	}
	name := commandName(cloned)
	response, gen, events, err := c.execCallLocked(cloned, name, started, timeout, stopCh)
	c.deliverEvents(events)
	return response, gen, err
}

func (c *Connection) execCallLocked(
	cloned map[string]any,
	name string,
	started time.Time,
	timeout time.Duration,
	stopCh <-chan struct{},
) (map[string]any, int, []TelemetryEvent, error) {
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
		return nil, -1, c.takeEventsLocked(), err
	}
	c.reqCounter++
	cloned["reqId"] = "go-" + strconv.Itoa(c.reqCounter)
	response, err := c.roundTripLocked(cloned, timeout)
	if err != nil {
		c.queueEventLocked("command", name, time.Since(started), err)
		c.queueEventLocked("error", name, time.Since(started), err)
		return nil, -1, c.takeEventsLocked(), err
	}
	if !asBool(response["ok"]) {
		message := asString(response["error"])
		if message == "" {
			message = "unknown server error"
		}
		commandErr := &CommandError{Message: message}
		c.queueEventLocked("command", name, time.Since(started), commandErr)
		c.queueEventLocked("error", name, time.Since(started), commandErr)
		return nil, -1, c.takeEventsLocked(), commandErr
	}
	gen := int(c.generation.Load())
	c.queueEventLocked("command", name, time.Since(started), nil)
	return response, gen, c.takeEventsLocked(), nil
}

// Hello performs protocol negotiation; the response carries protocolVersion.
func (c *Connection) Hello() (map[string]any, error) {
	return c.Call(map[string]any{
		"cmd":             "Hello",
		"protocolVersion": ProtocolVersion,
		"capabilities":    []string{"pipelining", "separate-job-name"},
	})
}

// Ping answers true when the server replies pong.
func (c *Connection) Ping() (bool, error) {
	response, err := c.Call(map[string]any{"cmd": "Ping"})
	if err != nil {
		return false, err
	}
	return asBool(asMap(response["data"])["pong"]), nil
}

// Close shuts the socket down; the next Call reconnects.
func (c *Connection) Close() {
	c.mu.Lock()
	c.closeLocked()
	events := c.takeEventsLocked()
	c.mu.Unlock()
	c.deliverEvents(events)
}

// ---------------------------------------------------------------- internals

func (c *Connection) closeLocked() {
	c.connected.Store(false)
	if c.reader != nil {
		c.reader.Reset(nil)
	}
	c.readerConn = nil
	c.readBuf = nil
	if c.conn != nil {
		c.ioMu.Lock()
		c.activeConn = nil
		c.ioMu.Unlock()
		_ = c.conn.Close()
		c.conn = nil
		c.queueEventLocked("close", "", 0, nil)
	}
}
