package bunqueue

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

func pipeConnectionWithRawBody(t *testing.T, body []byte) *Connection {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		defer serverConn.Close()
		if err := readAndDiscardFrame(serverConn); err != nil {
			return
		}
		_, _ = serverConn.Write(encodeRawFrame(t, body))
	}()
	conn := &Connection{
		opts:         Options{CommandTimeout: 2 * time.Second}.withDefaults(),
		conn:         clientConn,
		activeConn:   clientConn,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)
	t.Cleanup(func() {
		conn.Close()
		_ = clientConn.Close()
		_ = serverConn.Close()
		<-srvDone
	})
	return conn
}

func TestAuditRegressionReadExactlyIncrementalNoUpfrontAllocation(t *testing.T) {
	// 4-byte length claiming 64 MiB followed by immediate EOF: must NOT allocate 64 MiB upfront.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], MaxFrameSize)
	clientConn, serverConn := net.Pipe()
	srvReady := make(chan struct{})
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		close(srvReady)
		defer serverConn.Close()
		if err := readAndDiscardFrame(serverConn); err != nil {
			return
		}
		_, _ = serverConn.Write(hdr[:])
	}()
	<-srvReady
	conn := &Connection{
		opts:         Options{CommandTimeout: 2 * time.Second}.withDefaults(),
		conn:         clientConn,
		activeConn:   clientConn,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)
	defer func() {
		conn.Close()
		_ = clientConn.Close()
		_ = serverConn.Close()
		<-srvDone
	}()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := conn.Call(map[string]any{"cmd": "Ping"})
	runtime.ReadMemStats(&after)

	var connErr *ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("truncated 64 MiB header error = %T (%v), want *ConnectionError", err, err)
	}
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 2*1024*1024 {
		t.Fatalf("4-byte 64 MiB header + EOF allocated %d bytes (upfront OOM DoS!)", delta)
	}
}

func TestAuditRegressionMsgpackPreValidatorOOMDepthAndTrailingBytes(t *testing.T) {
	if os.Getenv("BUNQUEUE_MSGPACK_OOM_CHILD") == "1" {
		debug.SetMemoryLimit(64 << 20)
		vectors := []struct {
			name string
			body []byte
		}{
			{"map32_max", []byte{0xdf, 0xff, 0xff, 0xff, 0xff}},
			{"array32_max", []byte{0xdd, 0xff, 0xff, 0xff, 0xff}},
			{"bin32_max", []byte{0xc6, 0xff, 0xff, 0xff, 0xff}},
			{"str32_max", []byte{0xdb, 0xff, 0xff, 0xff, 0xff}},
			{"ext32_max", []byte{0xc9, 0xff, 0xff, 0xff, 0xff, 0x00}},
		}
		for _, vec := range vectors {
			conn := pipeConnectionWithRawBody(t, vec.body)
			_, err := conn.Call(map[string]any{"cmd": "Ping"})
			var connErr *ConnectionError
			if !errors.As(err, &connErr) {
				t.Fatalf("%s: got %T (%v), want *ConnectionError", vec.name, err, err)
			}
			if conn.IsConnected() {
				t.Fatalf("%s: socket must be closed on malformed msgpack", vec.name)
			}
		}
		return
	}

	t.Run("OOM vectors rejected without fatal allocation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuditRegressionMsgpackPreValidatorOOMDepthAndTrailingBytes$")
		child.Env = append(os.Environ(), "BUNQUEUE_MSGPACK_OOM_CHILD=1", "BUNQUEUE_TEST_UNIT_ONLY=1")
		if output, err := child.CombinedOutput(); err != nil {
			t.Fatalf("msgpack OOM child crashed/failed: %v\n%s", err, output)
		}
	})

	t.Run("incoming nesting depth > 128 rejected", func(t *testing.T) {
		// Map {"ok": true, "reqId": "go-1", "x": [[...]]} with 150 nested arrays.
		var buf bytes.Buffer
		buf.WriteByte(0x83) // fixmap 3
		buf.Write([]byte{0xa2, 'o', 'k', 0xc3})
		buf.Write([]byte{0xa5, 'r', 'e', 'q', 'I', 'd', 0xa4, 'g', 'o', '-', '1'})
		buf.Write([]byte{0xa1, 'x'})
		for range 150 {
			buf.WriteByte(0x91) // fixarray 1
		}
		buf.WriteByte(0x01)

		conn := pipeConnectionWithRawBody(t, buf.Bytes())
		_, err := conn.Call(map[string]any{"cmd": "Ping"})
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("deep incoming frame got %T (%v), want *ConnectionError", err, err)
		}
		if conn.IsConnected() {
			t.Fatal("deep incoming frame must close socket")
		}
	})

	t.Run("outgoing nesting depth > 128 rejected", func(t *testing.T) {
		nested := any("leaf")
		for range 150 {
			nested = map[string]any{"n": nested}
		}
		_, err := encodeFrame(map[string]any{"cmd": "PUSH", "data": nested})
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("deep outgoing frame got %T (%v), want *ConnectionError", err, err)
		}
	})

	t.Run("trailing garbage bytes rejected", func(t *testing.T) {
		valid, err := encodeFrame(map[string]any{"ok": true, "reqId": "go-1"})
		if err != nil {
			t.Fatal(err)
		}
		withTrailing := append(append([]byte{}, valid...), 0x00)
		conn := pipeConnectionWithRawBody(t, withTrailing)
		_, err = conn.Call(map[string]any{"cmd": "Ping"})
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("trailing garbage got %T (%v), want *ConnectionError", err, err)
		}
		if conn.IsConnected() {
			t.Fatal("trailing garbage frame must close socket")
		}
	})
}

func writeRawMsgpackFrame(t *testing.T, w io.Writer, body []byte) {
	t.Helper()
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatal(err)
	}
}

func readAndDiscardFrame(r io.Reader) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	_, err := io.CopyN(io.Discard, r, int64(n))
	return err
}

func TestAuditRegressionReqIDCorrelationPreParseErrorAndDesync(t *testing.T) {
	runPipeCase := func(t *testing.T, replyBody []byte) (map[string]any, error, bool, time.Duration) {
		t.Helper()
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()

		go func() {
			if err := readAndDiscardFrame(serverConn); err != nil {
				return
			}
			writeRawMsgpackFrame(t, serverConn, replyBody)
			// Keep socket open to catch infinite-loop / 30s hang bugs!
			_, _ = io.Copy(io.Discard, serverConn)
		}()

		conn := &Connection{
			opts:         Options{CommandTimeout: 500 * time.Millisecond}.withDefaults(),
			conn:         clientConn,
			activeConn:   clientConn,
			hasConnected: true,
		}
		conn.connected.Store(true)
		conn.generation.Store(0)
		started := time.Now()
		resp, err := conn.Call(map[string]any{"cmd": "Ping"})
		return resp, err, conn.IsConnected(), time.Since(started)
	}

	t.Run("ok:false with ext-0 nil reqId returns CommandError immediately", func(t *testing.T) {
		// {"ok": false, "error": "Invalid command format", "reqId": ext(0, 0x00)}
		var buf bytes.Buffer
		buf.WriteByte(0x83) // fixmap 3
		buf.Write([]byte{0xa2, 'o', 'k', 0xc2})
		msg := "Invalid command format"
		buf.Write([]byte{0xa5, 'e', 'r', 'r', 'o', 'r', byte(0xa0 | len(msg))})
		buf.WriteString(msg)
		buf.Write([]byte{0xa5, 'r', 'e', 'q', 'I', 'd', 0xd4, 0x00, 0x00}) // fixext1 type 0

		_, err, _, elapsed := runPipeCase(t, buf.Bytes())
		var cmdErr *CommandError
		if !errors.As(err, &cmdErr) || !strings.Contains(cmdErr.Message, msg) {
			t.Fatalf("got %T (%v) after %v, want *CommandError(%q)", err, err, elapsed, msg)
		}
		if elapsed > 250*time.Millisecond {
			t.Fatalf("pre-parse error hung for %v", elapsed)
		}
	})

	t.Run("ok:false without reqId returns CommandError immediately", func(t *testing.T) {
		body, err := encodeFrame(map[string]any{"ok": false, "error": "Frame too large"})
		if err != nil {
			t.Fatal(err)
		}
		_, err, _, elapsed := runPipeCase(t, body)
		var cmdErr *CommandError
		if !errors.As(err, &cmdErr) || !strings.Contains(cmdErr.Message, "Frame too large") {
			t.Fatalf("got %T (%v), want *CommandError", err, err)
		}
		if elapsed > 250*time.Millisecond {
			t.Fatalf("pre-parse error hung for %v", elapsed)
		}
	})

	t.Run("mismatched reqId tears down connection immediately", func(t *testing.T) {
		body, err := encodeFrame(map[string]any{"ok": true, "reqId": "go-999"})
		if err != nil {
			t.Fatal(err)
		}
		_, err, connected, elapsed := runPipeCase(t, body)
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("mismatched reqId got %T (%v) after %v, want *ConnectionError", err, err, elapsed)
		}
		if connected {
			t.Fatal("mismatched reqId must tear down connection")
		}
		if elapsed > 250*time.Millisecond {
			t.Fatalf("mismatched reqId looped/hung for %v", elapsed)
		}
	})

	t.Run("ok:true missing reqId rejected as desynced", func(t *testing.T) {
		body, err := encodeFrame(map[string]any{"ok": true, "count": 42})
		if err != nil {
			t.Fatal(err)
		}
		_, err, connected, _ := runPipeCase(t, body)
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("ok:true without reqId got %T (%v), want *ConnectionError", err, err)
		}
		if connected {
			t.Fatal("unsolicited ok:true without reqId must tear down connection")
		}
	})

	t.Run("ok:true with nil reqId rejected as desynced", func(t *testing.T) {
		body, err := encodeFrame(map[string]any{"ok": true, "reqId": nil})
		if err != nil {
			t.Fatal(err)
		}
		_, err, connected, _ := runPipeCase(t, body)
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("ok:true with nil reqId got %T (%v), want *ConnectionError", err, err)
		}
		if connected {
			t.Fatal("ok:true with nil reqId must tear down connection")
		}
	})
}

func TestAuditRegressionGetJobLogsFormatsMapEntries(t *testing.T) {
	direct := testQueue(t, "logs-q")
	job, err := direct.Add("log-job", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Log("started", "info"); err != nil {
		t.Fatal(err)
	}
	if err := job.Log("retrying", "warn"); err != nil {
		t.Fatal(err)
	}

	proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		data, ok := resp["data"].(map[string]any)
		if !ok {
			return proxyAction{kind: proxyForward}
		}
		existing := append([]any{}, asSlice(data["logs"])...)
		existing = append(existing,
			map[string]any{"timestamp": float64(1700000002000), "message": "no-level"},
			"[error] plain-string",
		)
		newData := make(map[string]any, len(data))
		for k, v := range data {
			newData[k] = v
		}
		newData["logs"] = existing
		mutated := make(map[string]any, len(resp))
		for k, v := range resp {
			mutated[k] = v
		}
		mutated["data"] = newData
		return proxyAction{kind: proxyReply, reply: mutated}
	})
	q := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: proxy.port})
	defer q.Close()
	logs, err := q.GetJobLogs(job.ID())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"[info] started", "[warn] retrying", "no-level", "[error] plain-string"}
	if len(logs) != len(want) {
		t.Fatalf("logs = %#v, want %#v", logs, want)
	}
	for i := range want {
		if logs[i] != want[i] {
			t.Fatalf("logs[%d] = %q, want %q (all=%#v)", i, logs[i], want[i], logs)
		}
	}
}

func TestAuditRegressionGroupIDIntSafeBoundsAndFloat32(t *testing.T) {
	if _, err := optionsToWire(JobOptions{"groupId": int(1 << 53)}); err == nil {
		t.Fatal("unsafe positive int groupId must be rejected")
	}
	if _, err := optionsToWire(JobOptions{"groupId": int(-(1 << 53))}); err == nil {
		t.Fatal("unsafe negative int groupId must be rejected")
	}
	wire, err := optionsToWire(JobOptions{"groupId": int(9007199254740991)})
	if err != nil || wire["groupId"] != "9007199254740991" {
		t.Fatalf("max safe int groupId = (%#v, %v), want 9007199254740991", wire, err)
	}
	wireF32, err := optionsToWire(JobOptions{"groupId": float32(42)})
	if err != nil || wireF32["groupId"] != "42" {
		t.Fatalf("safe float32 groupId = (%#v, %v), want 42", wireF32, err)
	}
	for name, val := range map[string]any{
		"float32 frac": float32(1.5),
		"float32 NaN":  float32(math.NaN()),
		"float32 Inf":  float32(math.Inf(1)),
		"float32 huge": float32(1e20),
	} {
		if _, err := optionsToWire(JobOptions{"groupId": val}); err == nil {
			t.Fatalf("%s must be rejected", name)
		}
	}
}

func TestAuditRegressionNewConnectionClonesTLSOptions(t *testing.T) {
	tlsOpts := &TLSOptions{ServerName: "initial.example.com", InsecureSkipVerify: false}
	conn := NewConnection(Options{Host: "127.0.0.1", Port: 1, TLS: tlsOpts})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tlsOpts.ServerName = "mutated.example.com"
		tlsOpts.InsecureSkipVerify = true
	}()
	wg.Wait()

	if conn.opts.TLS == nil || conn.opts.TLS.ServerName != "initial.example.com" || conn.opts.TLS.InsecureSkipVerify {
		t.Fatalf("NewConnection aliased caller *TLSOptions: %+v", conn.opts.TLS)
	}
}

func TestAuditRegressionAuthBoundedByConnectTimeout(t *testing.T) {
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "Auth" {
			return proxyAction{kind: proxyHold}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	conn := NewConnection(Options{
		Host:           "127.0.0.1",
		Port:           proxy.port,
		Token:          "secret",
		ConnectTimeout: 120 * time.Millisecond,
		CommandTimeout: 5 * time.Second,
	})
	defer conn.Close()

	started := time.Now()
	err := conn.EnsureConnected()
	elapsed := time.Since(started)
	var timeoutErr *CommandTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("auth timeout got %T (%v) after %v, want *CommandTimeoutError", err, err, elapsed)
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("authenticateLocked ignored ConnectTimeout (took %v, want < 600ms)", elapsed)
	}
}

func TestAuditRegressionJsSafePrefixSubSliceNotCyclic(t *testing.T) {
	a := make([]any, 2)
	a[0] = "ok"
	a[1] = a[0:1] // non-empty prefix sub-slice: same ptr, different len, NOT a cycle!
	got, err := jsSafe(a)
	if err != nil {
		t.Fatalf("non-empty prefix sub-slice falsely flagged as cyclic: %v", err)
	}
	outer, ok := got.([]any)
	if !ok || len(outer) != 2 {
		t.Fatalf("unexpected result: %#v", got)
	}
	inner, ok := outer[1].([]any)
	if !ok || len(inner) != 1 || inner[0] != "ok" {
		t.Fatalf("unexpected inner prefix slice: %#v", outer[1])
	}

	// True slice cycles must still fail.
	cyc1 := make([]any, 1)
	cyc1[0] = cyc1
	if _, err := jsSafe(cyc1); err == nil {
		t.Fatal("direct slice cycle must fail")
	}
	cyc2 := make([]any, 2)
	cyc2[0] = cyc2[0:1]
	if _, err := jsSafe(cyc2); err == nil {
		t.Fatal("prefix self-cycle must fail")
	}
}

func TestAuditRegressionFlowGetFlowUsesCallFlowAndRejectsMalformedJob(t *testing.T) {
	t.Run("uses callFlow transport", func(t *testing.T) {
		q := testQueue(t, "flow-get")
		proxy := startRealTCPProxy(t, shared.port, nil, nil)
		fp := NewFlowProducer(Options{Host: "127.0.0.1", Port: proxy.port})
		defer fp.Close()

		created, err := fp.Add(FlowJob{
			Name:      "root",
			QueueName: q.Name,
			Data:      map[string]any{"k": "v"},
		})
		if err != nil {
			t.Fatal(err)
		}
		node, err := fp.GetFlow(created.Job.ID(), 0)
		if err != nil || node == nil || node.Job.ID() != created.Job.ID() {
			t.Fatalf("GetFlow via real transport = (%v, %v)", node, err)
		}
		getJobCalls := 0
		for _, cmd := range proxy.Commands() {
			if asString(cmd["cmd"]) == "GetJob" {
				getJobCalls++
			}
		}
		if getJobCalls != 1 {
			t.Fatalf("GetJob calls = %d, want 1", getJobCalls)
		}
	})

	q := testQueue(t, "flow-bad-job")
	added, err := q.Add("root", map[string]any{"k": "v"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, jobField := range map[string]any{
		"non-map string": "corrupted",
		"non-map int":    123,
		"empty map":      map[string]any{},
		"map without id": map[string]any{"name": "orphan"},
	} {
		t.Run("rejects malformed job: "+name, func(t *testing.T) {
			proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
				mutated := make(map[string]any, len(resp)+1)
				for k, v := range resp {
					mutated[k] = v
				}
				mutated["job"] = jobField
				return proxyAction{kind: proxyReply, reply: mutated}
			})
			fp := NewFlowProducer(Options{Host: "127.0.0.1", Port: proxy.port})
			defer fp.Close()
			node, err := fp.GetFlow(added.ID(), -1)
			if err == nil || node != nil {
				t.Fatalf("GetFlow with %s = (%v, %v), want error", name, node, err)
			}
		})
	}
}

type chunkedConn struct {
	net.Conn
	maxChunk int
}

func (c *chunkedConn) Read(p []byte) (int, error) {
	if len(p) > c.maxChunk {
		p = p[:c.maxChunk]
	}
	return c.Conn.Read(p)
}

func TestAuditRegressionMsgpackValidatorBoundariesAndMultiChunkRead(t *testing.T) {
	// Depth 128 nested empty-at-bottom arrays passes; depth 129 fails.
	buildNestedArrays := func(depth int) []byte {
		out := make([]byte, depth)
		for i := 0; i < depth-1; i++ {
			out[i] = 0x91 // fixarray 1
		}
		out[depth-1] = 0x90 // empty fixarray
		return out
	}
	if err := validateMsgpackFrame(buildNestedArrays(maxMsgpackDepth)); err != nil {
		t.Fatalf("depth %d must be valid: %v", maxMsgpackDepth, err)
	}
	if err := validateMsgpackFrame(buildNestedArrays(maxMsgpackDepth + 1)); err == nil {
		t.Fatalf("depth %d must be rejected", maxMsgpackDepth+1)
	}

	// Outgoing jsSafe depth 128 passes; 129 fails.
	buildNestedMaps := func(depth int) any {
		v := any("leaf")
		for range depth {
			v = map[string]any{"n": v}
		}
		return v
	}
	if _, err := jsSafe(buildNestedMaps(maxMsgpackDepth)); err != nil {
		t.Fatalf("jsSafe depth %d must be valid: %v", maxMsgpackDepth, err)
	}
	if _, err := jsSafe(buildNestedMaps(maxMsgpackDepth + 1)); err == nil {
		t.Fatalf("jsSafe depth %d must be rejected", maxMsgpackDepth+1)
	}

	// Unused format byte 0xc1 must be rejected.
	if err := validateMsgpackFrame([]byte{0xc1}); err == nil {
		t.Fatal("reserved msgpack byte 0xc1 must be rejected")
	}

	// Multi-chunk read > 64 KiB (200 KiB payload) across 1024-byte chunks succeeds cleanly
	// over a real TCP connection against the live broker.
	q := testQueue(t, "multi-chunk-read")
	bigText := strings.Repeat("A", 200*1024)
	added, err := q.Add("big-job", map[string]any{"blob": bigText}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", shared.port), 5*time.Second)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	socket := &chunkedConn{Conn: raw, maxChunk: 1024}
	conn := NewConnection(Options{Host: "127.0.0.1", Port: shared.port})
	conn.conn = socket
	conn.activeConn = socket
	conn.hasConnected = true
	conn.connected.Store(true)
	conn.generation.Store(0)
	defer conn.Close()

	fetched, err := NewQueueWithConnection(q.Name, conn).GetJob(added.ID())
	if err != nil {
		t.Fatalf("multi-chunk >64KiB read failed: %v", err)
	}
	if got := asString(asMap(fetched.Data())["blob"]); got != bigText {
		t.Fatalf("multi-chunk payload length = %d, want %d", len(got), len(bigText))
	}
}

func TestAuditRegressionZeroCopyFramedWrite(t *testing.T) {
	qname := uniqueName("zero-copy-write")
	bigPayload := strings.Repeat("Z", 180*1024)
	received := make(chan map[string]any, 1)

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		if cmd == "PUSH" {
			select {
			case received <- req:
			default:
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	queue := NewQueue(qname, Options{
		Host:           "127.0.0.1",
		Port:           proxy.port,
		CommandTimeout: 5 * time.Second,
	})
	t.Cleanup(func() {
		_ = queue.Obliterate()
		queue.Close()
	})

	added, err := queue.Add("big-write", map[string]any{"blob": bigPayload}, nil)
	if err != nil {
		t.Fatalf("zero-copy framed write failed: %v", err)
	}
	select {
	case cmd := <-received:
		if got := asString(asMap(cmd["data"])["blob"]); got != bigPayload {
			t.Fatalf("received payload len = %d, want %d", len(got), len(bigPayload))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for proxied PUSH read")
	}

	fetched, err := queue.GetJob(added.ID())
	if err != nil {
		t.Fatalf("GetJob after zero-copy write failed: %v", err)
	}
	if got := asString(asMap(fetched.Data())["blob"]); got != bigPayload {
		t.Fatalf("broker payload len = %d, want %d", len(got), len(bigPayload))
	}
}

func TestJsSafeFastPathUintptrAndIntTypes(t *testing.T) {
	payload := map[string]any{
		"uptrSmall": uintptr(42),
		"uptrLarge": uintptr(int64(int32Max) + 1),
		"i":         int(7),
		"i32":       int32(-123),
		"i16":       int16(16),
		"i8":        int8(-8),
		"u":         uint(9),
		"u32":       uint32(32),
		"u16":       uint16(16),
		"u8":        uint8(8),
	}
	encoded, err := encodeFrame(payload)
	if err != nil {
		t.Fatalf("encodeFrame failed on uintptr/int fast-path payload: %v", err)
	}
	var decoded map[string]any
	if err := msgpack.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("msgpack.Unmarshal failed: %v", err)
	}
	if decoded["uptrSmall"] != int64(42) && decoded["uptrSmall"] != uint64(42) && decoded["uptrSmall"] != int8(42) {
		t.Fatalf("unexpected uptrSmall decoded value: %T(%#v)", decoded["uptrSmall"], decoded["uptrSmall"])
	}
	if got, ok := decoded["uptrLarge"].(float64); !ok || got != float64(int64(int32Max)+1) {
		t.Fatalf("uptrLarge must travel as float64, got %T(%#v)", decoded["uptrLarge"], decoded["uptrLarge"])
	}
}
