package bunqueue

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

type proxyActionKind int

const (
	proxyForward proxyActionKind = iota
	proxyHold
	proxyDrop
	proxyReply
	proxyRawBytes
	proxyDelay
)

type proxyAction struct {
	kind     proxyActionKind
	reply    map[string]any
	rawBytes []byte
	delay    time.Duration
}

type realTCPProxy struct {
	port         int
	upstreamPort int
	ln           net.Listener
	mu           sync.Mutex
	commands     []map[string]any
	conns        map[net.Conn]struct{}
	closed       bool
	wg           sync.WaitGroup
	onRequest    func(cmd string, req map[string]any) proxyAction
	onResponse   func(resp map[string]any) proxyAction
}

func startRealTCPProxy(
	t *testing.T,
	upstreamPort int,
	onRequest func(cmd string, req map[string]any) proxyAction,
	onResponse func(resp map[string]any) proxyAction,
) *realTCPProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen real proxy: %v", err)
	}
	p := &realTCPProxy{
		port:         ln.Addr().(*net.TCPAddr).Port,
		upstreamPort: upstreamPort,
		ln:           ln,
		conns:        make(map[net.Conn]struct{}),
		onRequest:    onRequest,
		onResponse:   onResponse,
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

func (p *realTCPProxy) Commands() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]map[string]any, len(p.commands))
	copy(out, p.commands)
	return out
}

func (p *realTCPProxy) track(c net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = c.Close()
		return
	}
	p.conns[c] = struct{}{}
}

func (p *realTCPProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func (p *realTCPProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.track(client)
		p.wg.Add(1)
		go p.serve(client)
	}
}

const maxProxyFrameSize = 64 * 1024 * 1024

func readProxyFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxProxyFrameSize {
		return nil, fmt.Errorf("invalid proxy frame length: %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}

func writeProxyRawFrame(w io.Writer, body []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

func writeProxyMapFrame(w io.Writer, payload map[string]any) error {
	body, err := msgpack.Marshal(payload)
	if err != nil {
		return err
	}
	return writeProxyRawFrame(w, body)
}

func (p *realTCPProxy) serve(client net.Conn) {
	defer p.wg.Done()
	defer p.untrack(client)

	upstream, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", p.upstreamPort), 5*time.Second)
	if err != nil {
		return
	}
	p.track(upstream)
	defer p.untrack(upstream)

	var clientWriteMu sync.Mutex
	var inner sync.WaitGroup
	inner.Add(1)
	go func() {
		defer inner.Done()
		defer func() { _ = client.Close() }()
		for {
			body, err := readProxyFrame(upstream)
			if err != nil {
				return
			}
			if p.onResponse == nil {
				clientWriteMu.Lock()
				werr := writeProxyRawFrame(client, body)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
				continue
			}
			var resp map[string]any
			if err := msgpack.Unmarshal(body, &resp); err != nil {
				clientWriteMu.Lock()
				werr := writeProxyRawFrame(client, body)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
				continue
			}
			act := p.onResponse(resp)
			switch act.kind {
			case proxyHold:
				continue
			case proxyDrop:
				return
			case proxyReply:
				clientWriteMu.Lock()
				werr := writeProxyMapFrame(client, act.reply)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
			case proxyRawBytes:
				clientWriteMu.Lock()
				_, werr := client.Write(act.rawBytes)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
			case proxyDelay:
				time.Sleep(act.delay)
				clientWriteMu.Lock()
				werr := writeProxyRawFrame(client, body)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
			default:
				clientWriteMu.Lock()
				werr := writeProxyRawFrame(client, body)
				clientWriteMu.Unlock()
				if werr != nil {
					return
				}
			}
		}
	}()

	for {
		body, err := readProxyFrame(client)
		if err != nil {
			break
		}
		var req map[string]any
		if err := msgpack.Unmarshal(body, &req); err != nil {
			if err := writeProxyRawFrame(upstream, body); err != nil {
				break
			}
			continue
		}
		cmd, _ := req["cmd"].(string)
		p.mu.Lock()
		p.commands = append(p.commands, req)
		p.mu.Unlock()

		act := proxyAction{kind: proxyForward}
		if p.onRequest != nil {
			act = p.onRequest(cmd, req)
		}
		switch act.kind {
		case proxyHold:
			continue
		case proxyDrop:
			_ = client.Close()
			_ = upstream.Close()
			inner.Wait()
			return
		case proxyReply:
			reply := make(map[string]any, len(act.reply)+1)
			for k, v := range act.reply {
				reply[k] = v
			}
			if reqID, ok := req["reqId"]; ok {
				if _, exists := reply["reqId"]; !exists {
					reply["reqId"] = reqID
				}
			}
			clientWriteMu.Lock()
			werr := writeProxyMapFrame(client, reply)
			clientWriteMu.Unlock()
			if werr != nil {
				_ = upstream.Close()
				inner.Wait()
				return
			}
		case proxyRawBytes:
			clientWriteMu.Lock()
			_, werr := client.Write(act.rawBytes)
			clientWriteMu.Unlock()
			if werr != nil {
				_ = upstream.Close()
				inner.Wait()
				return
			}
		case proxyDelay:
			time.Sleep(act.delay)
			if err := writeProxyRawFrame(upstream, body); err != nil {
				_ = upstream.Close()
				inner.Wait()
				return
			}
		default:
			if err := writeProxyRawFrame(upstream, body); err != nil {
				_ = upstream.Close()
				inner.Wait()
				return
			}
		}
	}
	_ = upstream.Close()
	inner.Wait()
}

func (p *realTCPProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.conns = make(map[net.Conn]struct{})
	p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
}
