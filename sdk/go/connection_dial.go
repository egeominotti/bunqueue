package bunqueue

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"
)

func (c *Connection) ensureConnectedLocked() error {
	if c.isCallStopped() {
		return &ConnectionError{Message: "connection stopped"}
	}
	if c.conn != nil {
		return nil
	}
	address := net.JoinHostPort(c.opts.Host, strconv.Itoa(c.opts.Port))
	connectDeadline := time.Now().Add(c.opts.ConnectTimeout)
	ctx, cancel := context.WithDeadline(context.Background(), connectDeadline)
	c.ioMu.Lock()
	c.cancelDial = cancel
	stopped := c.isCallStoppedLocked()
	if !stopped {
		c.interrupted.Store(false)
	}
	c.ioMu.Unlock()
	if stopped {
		cancel()
	}
	var conn net.Conn
	var err error
	if c.opts.TLS != nil {
		conn, err = c.dialTLS(ctx, address)
	} else {
		dialer := &net.Dialer{Timeout: c.opts.ConnectTimeout}
		conn, err = dialer.DialContext(ctx, "tcp", address)
	}
	c.ioMu.Lock()
	c.cancelDial = nil
	c.ioMu.Unlock()
	cancel()
	if err != nil {
		connectionErr := &ConnectionError{Message: fmt.Sprintf("connect to %s failed: %v", address, err)}
		c.queueEventLocked("error", "", 0, connectionErr)
		return connectionErr
	}
	c.conn = conn
	c.ioMu.Lock()
	c.activeConn = conn
	stopped = c.isCallStoppedLocked()
	if !stopped {
		c.interrupted.Store(false)
	}
	c.ioMu.Unlock()
	if stopped {
		c.closeLocked()
		return &ConnectionError{Message: "connection stopped"}
	}
	reconnecting := c.hasConnected
	if c.opts.Token != "" {
		remaining := time.Until(connectDeadline)
		if remaining <= 0 {
			c.closeLocked()
			timeoutErr := &CommandTimeoutError{Message: "command timed out (socket torn down, will reconnect)"}
			c.queueEventLocked("timeout", "", 0, timeoutErr)
			c.queueEventLocked("auth", "Auth", 0, timeoutErr)
			return timeoutErr
		}
		if err := c.authenticateLocked(remaining); err != nil {
			return err
		}
	}
	c.generation.Add(1)
	c.connected.Store(true)
	c.hasConnected = true
	if reconnecting {
		c.queueEventLocked("reconnect", "", 0, nil)
	}
	c.queueEventLocked("connected", "", 0, nil)
	if c.opts.Token != "" {
		c.queueEventLocked("auth", "Auth", 0, nil)
	}
	return nil
}

func (c *Connection) authenticateLocked(timeout time.Duration) error {
	response, err := c.roundTripLocked(
		map[string]any{"cmd": "Auth", "token": c.opts.Token, "reqId": "go-auth"},
		timeout,
	)
	if err != nil {
		c.closeLocked()
		c.queueEventLocked("auth", "Auth", 0, err)
		return err
	}
	if !asBool(response["ok"]) {
		c.closeLocked()
		message := asString(response["error"])
		if message == "" {
			message = "authentication failed"
		}
		authErr := &AuthError{Message: message}
		c.queueEventLocked("auth", "Auth", 0, authErr)
		return authErr
	}
	return nil
}

func (c *Connection) dialTLS(ctx context.Context, address string) (net.Conn, error) {
	config := &tls.Config{
		ServerName:         c.opts.TLS.ServerName,
		InsecureSkipVerify: c.opts.TLS.InsecureSkipVerify,
	}
	if config.ServerName == "" {
		config.ServerName = c.opts.Host
	}
	if c.opts.TLS.CAFile != "" {
		pem, err := os.ReadFile(c.opts.TLS.CAFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificates parsed from %s", c.opts.TLS.CAFile)
		}
		config.RootCAs = pool
	}
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: c.opts.ConnectTimeout},
		Config:    config,
	}
	return dialer.DialContext(ctx, "tcp", address)
}
