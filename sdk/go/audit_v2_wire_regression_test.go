package bunqueue

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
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

func TestAuditRegressionReadExactlyIncrementalNoUpfrontAllocation(t *testing.T) {
	// 4-byte length claiming 64 MiB followed by immediate EOF: must NOT allocate 64 MiB upfront.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], MaxFrameSize)
	socket := &scriptedConn{read: bytes.NewReader(hdr[:])}
	conn := &Connection{
		opts:         Options{}.withDefaults(),
		conn:         socket,
		activeConn:   socket,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)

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
			conn, _ := scriptedConnectionWithBodies(t, vec.body)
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

		conn, _ := scriptedConnectionWithBodies(t, buf.Bytes())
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
		conn, _ := scriptedConnectionWithBodies(t, withTrailing)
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
	reply, err := encodeFrame(map[string]any{
		"ok":    true,
		"reqId": "go-1",
		"data": map[string]any{
			"logs": []any{
				map[string]any{"timestamp": float64(1700000000000), "level": "info", "message": "started"},
				map[string]any{"timestamp": float64(1700000001000), "level": "warn", "message": "retrying"},
				map[string]any{"timestamp": float64(1700000002000), "message": "no-level"},
				"[error] plain-string",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn, _ := scriptedConnectionWithBodies(t, reply)
	q := NewQueueWithConnection("logs-q", conn)
	logs, err := q.GetJobLogs("job-1")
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
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		if asString(cmd["cmd"]) == "Auth" {
			time.Sleep(2 * time.Second)
		}
		return map[string]any{"ok": true}, false
	})

	conn := NewConnection(Options{
		Host:           "127.0.0.1",
		Port:           broker.port,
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
		var calls int
		fp := &FlowProducer{
			call: func(cmd map[string]any) (map[string]any, error) {
				calls++
				if asString(cmd["cmd"]) != "GetJob" {
					t.Fatalf("unexpected cmd: %#v", cmd)
				}
				return map[string]any{
					"ok":  true,
					"job": map[string]any{"id": "root-1", "name": "root", "data": map[string]any{"k": "v"}},
				}, nil
			},
		}
		node, err := fp.GetFlow("root-1", 0)
		if err != nil || node == nil || node.Job.ID() != "root-1" || calls != 1 {
			t.Fatalf("GetFlow via callFlow = (%v, %v, calls=%d)", node, err, calls)
		}
	})

	for name, jobField := range map[string]any{
		"non-map string": "corrupted",
		"non-map int":    123,
		"empty map":      map[string]any{},
		"map without id": map[string]any{"name": "orphan"},
	} {
		t.Run("rejects malformed job: "+name, func(t *testing.T) {
			fp := &FlowProducer{
				call: func(map[string]any) (map[string]any, error) {
					return map[string]any{"ok": true, "job": jobField}, nil
				},
			}
			node, err := fp.GetFlow("root-1", -1)
			if err == nil || node != nil {
				t.Fatalf("GetFlow with %s = (%v, %v), want error", name, node, err)
			}
		})
	}
}

type chunkedConn struct {
	scriptedConn
	maxChunk int
}

func (c *chunkedConn) Read(p []byte) (int, error) {
	if len(p) > c.maxChunk {
		p = p[:c.maxChunk]
	}
	return c.scriptedConn.Read(p)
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

	// Multi-chunk read > 64 KiB (200 KiB payload) across 1024-byte chunks succeeds cleanly.
	bigText := strings.Repeat("A", 200*1024)
	body, err := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "blob": bigText})
	if err != nil {
		t.Fatal(err)
	}
	frame := encodeRawFrame(t, body)
	socket := &chunkedConn{
		scriptedConn: scriptedConn{read: bytes.NewReader(frame)},
		maxChunk:     1024,
	}
	conn := &Connection{
		opts:         Options{}.withDefaults(),
		conn:         socket,
		activeConn:   socket,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)
	resp, err := conn.Call(map[string]any{"cmd": "Ping"})
	if err != nil {
		t.Fatalf("multi-chunk >64KiB read failed: %v", err)
	}
	if asString(resp["blob"]) != bigText {
		t.Fatalf("multi-chunk payload length = %d, want %d", len(asString(resp["blob"])), len(bigText))
	}
}

func TestAuditRegressionZeroCopyFramedWrite(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	bigPayload := strings.Repeat("Z", 180*1024)
	received := make(chan map[string]any, 1)
	errCh := make(chan error, 1)

	go func() {
		var hdr [4]byte
		if _, err := io.ReadFull(serverConn, hdr[:]); err != nil {
			errCh <- err
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		buf := make([]byte, n)
		if _, err := io.ReadFull(serverConn, buf); err != nil {
			errCh <- err
			return
		}
		var cmd map[string]any
		if err := msgpack.Unmarshal(buf, &cmd); err != nil {
			errCh <- err
			return
		}
		received <- cmd
		reply, _ := encodeFrame(map[string]any{"ok": true, "reqId": cmd["reqId"]})
		writeRawMsgpackFrame(t, serverConn, reply)
	}()

	conn := &Connection{
		opts:         Options{CommandTimeout: 3 * time.Second}.withDefaults(),
		conn:         clientConn,
		activeConn:   clientConn,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)

	if _, err := conn.Call(map[string]any{"cmd": "PUSH", "data": bigPayload}); err != nil {
		t.Fatalf("zero-copy framed write failed: %v", err)
	}
	select {
	case err := <-errCh:
		t.Fatal(err)
	case cmd := <-received:
		if asString(cmd["data"]) != bigPayload {
			t.Fatalf("received payload len = %d, want %d", len(asString(cmd["data"])), len(bigPayload))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server read")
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
