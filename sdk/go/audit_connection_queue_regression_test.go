package bunqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

func encodeRawFrame(t *testing.T, body []byte) []byte {
	t.Helper()
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)
	return frame
}

func scriptedConnectionWithBodies(t *testing.T, bodies ...[]byte) (*Connection, *scriptedConn) {
	t.Helper()
	var buf bytes.Buffer
	for _, body := range bodies {
		buf.Write(encodeRawFrame(t, body))
	}
	socket := &scriptedConn{read: bytes.NewReader(buf.Bytes())}
	conn := &Connection{
		opts:         Options{}.withDefaults(),
		conn:         socket,
		activeConn:   socket,
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)
	return conn, socket
}

func TestAuditRegressionFailedAuthDoesNotAdvanceGenerationOrEmitConnectedOrLeakSocket(t *testing.T) {
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		if asString(cmd["cmd"]) == "Auth" {
			return map[string]any{"ok": false, "error": "invalid token"}, false
		}
		return map[string]any{"ok": true}, false
	})

	recorder := &telemetryRecorder{}
	conn := NewConnection(Options{
		Host: "127.0.0.1", Port: broker.port, Token: "wrong", OnEvent: recorder.record,
	})
	defer conn.Close()

	for attempt := 1; attempt <= 2; attempt++ {
		_, err := conn.Call(map[string]any{"cmd": "Ping"})
		var authErr *AuthError
		if !errors.As(err, &authErr) {
			t.Fatalf("attempt %d: got %T (%v), want *AuthError", attempt, err, err)
		}
		if conn.Generation() != -1 {
			t.Fatalf("attempt %d: failed Auth advanced generation to %d, want -1", attempt, conn.Generation())
		}
		if conn.IsConnected() {
			t.Fatalf("attempt %d: failed Auth left socket connected", attempt)
		}
	}
	if recorder.has("connected") || recorder.has("reconnect") {
		t.Fatalf("failed Auth emitted connected/reconnect telemetry: %+v", recorder.events)
	}

	// Pre-write error inside Auth (oversized token > 64 MiB) must also close socket.
	oversized := NewConnection(Options{
		Host: "127.0.0.1", Port: broker.port, Token: strings.Repeat("a", MaxFrameSize+16),
	})
	defer oversized.Close()
	if err := oversized.EnsureConnected(); err == nil {
		t.Fatal("oversized Auth token must fail")
	}
	if oversized.IsConnected() {
		t.Fatal("pre-write Auth error leaked an open unauthenticated socket")
	}
	if oversized.Generation() != -1 {
		t.Fatalf("pre-write Auth error advanced generation to %d, want -1", oversized.Generation())
	}
}

func TestAuditRegressionNilDataPreservedOnPushCronAndUpdate(t *testing.T) {
	t.Run("PUSH preserves explicit nil data", func(t *testing.T) {
		body, err := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "id": "job-1"})
		if err != nil {
			t.Fatal(err)
		}
		conn, socket := scriptedConnectionWithBodies(t, body)
		queue := NewQueueWithConnection("nil-push", conn)
		if _, err := queue.Add("task", nil, nil); err != nil {
			t.Fatal(err)
		}
		written := decodeWrittenCommand(t, socket)
		if val, present := written["data"]; !present || val != nil {
			t.Fatalf("PUSH stripped explicit nil data: present=%v val=%#v cmd=%#v", present, val, written)
		}
	})

	t.Run("Cron preserves explicit nil data", func(t *testing.T) {
		conn, socket := scriptedConnection(t)
		queue := NewQueueWithConnection("nil-cron", conn)
		if err := queue.UpsertJobScheduler("s1", SchedulerRepeat{Pattern: "0 9 * * *"}, SchedulerTemplate{Data: nil}); err != nil {
			t.Fatal(err)
		}
		written := decodeWrittenCommand(t, socket)
		if val, present := written["data"]; !present || val != nil {
			t.Fatalf("Cron stripped explicit nil data: present=%v val=%#v cmd=%#v", present, val, written)
		}
	})

	t.Run("Update preserves explicit nil data", func(t *testing.T) {
		conn, socket := scriptedConnection(t)
		queue := NewQueueWithConnection("nil-update", conn)
		if err := queue.UpdateJobData("j1", nil); err != nil {
			t.Fatal(err)
		}
		written := decodeWrittenCommand(t, socket)
		if val, present := written["data"]; !present || val != nil {
			t.Fatalf("Update stripped explicit nil data: present=%v val=%#v cmd=%#v", present, val, written)
		}
	})
}

func TestAuditRegressionExtZeroMaliciousLengthDoesNotAllocateHugeBuffer(t *testing.T) {
	// MessagePack ext32 (0xc9) + 4-byte length (2 GiB - 1 = 0x7fffffff) + ext type 0 + 2 payload bytes.
	malicious := []byte{0xc9, 0x7f, 0xff, 0xff, 0xff, 0x00, 0xaa, 0xbb}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var out any
	err := msgpack.Unmarshal(malicious, &out)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("truncated ext-0 frame must return an error")
	}
	if after.TotalAlloc-before.TotalAlloc > 1024*1024 {
		t.Fatalf("malicious ext-0 length allocated %d bytes (OOM vector!)", after.TotalAlloc-before.TotalAlloc)
	}
}

func TestAuditRegressionConnectionCallNilAndNoCallerMutationOrConcurrentRace(t *testing.T) {
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		return map[string]any{"ok": true, "data": map[string]any{"pong": true}}, false
	})
	conn := NewConnection(Options{Host: "127.0.0.1", Port: broker.port})
	defer conn.Close()

	// Nil command must return an error cleanly instead of panicking.
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Call(nil) panicked: %v", r)
			}
		}()
		if _, err := conn.Call(nil); err == nil {
			t.Fatal("Call(nil) must return an error")
		}
	}()

	sharedCmd := map[string]any{"cmd": "Ping"}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := conn.Call(sharedCmd); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if _, mutated := sharedCmd["reqId"]; mutated {
		t.Fatalf("Call mutated caller's command map with reqId: %#v", sharedCmd)
	}
}

func TestAuditRegressionOptionsGroupDefinedJobOptionsAndSchedulerValidation(t *testing.T) {
	// Defined JobOptions nested under deduplication / debounce must not be dropped.
	wire, err := optionsToWire(JobOptions{
		"deduplication": JobOptions{"id": "k1", "ttl": 5000, "extend": true},
		"debounce":      JobOptions{"id": "d1", "ttl": 1000},
		"groupMaxSize":  25,
		"groupId":       "grp-1",
	})
	if err != nil {
		t.Fatalf("valid options failed: %v", err)
	}
	if wire["uniqueKey"] != "k1" || asInt(asMap(wire["dedup"])["ttl"]) != 5000 {
		t.Fatalf("defined JobOptions deduplication dropped: %#v", wire)
	}
	if wire["debounceId"] != "d1" || asInt(wire["debounceTtl"]) != 1000 {
		t.Fatalf("defined JobOptions debounce dropped: %#v", wire)
	}
	if wire["groupId"] != "grp-1" || asInt(wire["groupMaxSize"]) != 25 {
		t.Fatalf("groupId/groupMaxSize dropped: %#v", wire)
	}

	// Group object option.
	groupWire, err := optionsToWire(JobOptions{
		"group": JobOptions{"id": "g-nested", "maxSize": 10, "priority": 3},
	})
	if err != nil {
		t.Fatalf("group option failed: %v", err)
	}
	if groupWire["groupId"] != "g-nested" || asInt(groupWire["groupMaxSize"]) != 10 || asInt(groupWire["priority"]) != 3 {
		t.Fatalf("group option mapped incorrectly: %#v", groupWire)
	}

	// Invalid nested types & unknown keys must fail loudly.
	for name, opts := range map[string]JobOptions{
		"dedup non-map":     {"deduplication": "bad"},
		"dedup unknown key": {"deduplication": map[string]any{"id": "k", "bogus": 1}},
		"debounce non-map":  {"debounce": 123},
		"group non-map":     {"group": "bad"},
		"group unknown key": {"group": map[string]any{"id": "g", "unknown": 1}},
	} {
		if _, err := optionsToWire(opts); err == nil {
			t.Fatalf("%s must return an error", name)
		}
	}

	// UpsertJobScheduler validation: negative EveryMs and unknown template.Opts keys.
	conn, _ := scriptedConnection(t)
	queue := NewQueueWithConnection("sched-val", conn)
	if err := queue.UpsertJobScheduler("s1", SchedulerRepeat{EveryMs: -100}, SchedulerTemplate{}); err == nil {
		t.Fatal("negative repeat.EveryMs must return an error")
	}
	if err := queue.UpsertJobScheduler("s2", SchedulerRepeat{Pattern: "0 9 * * *"}, SchedulerTemplate{
		Opts: JobOptions{"unknownSchedulerOpt": true},
	}); err == nil {
		t.Fatal("unrecognized scheduler template.Opts key must return an error")
	}
}

func TestAuditRegressionConnectionSkipsServerEventFramesAndRejectsNilFrame(t *testing.T) {
	eventBody, err := encodeFrame(map[string]any{"type": "event", "event": map[string]any{"eventType": "completed"}})
	if err != nil {
		t.Fatal(err)
	}
	replyBody, err := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "count": 7})
	if err != nil {
		t.Fatal(err)
	}
	conn, _ := scriptedConnectionWithBodies(t, eventBody, replyBody)
	resp, err := conn.Call(map[string]any{"cmd": "Count", "queue": "q"})
	if err != nil {
		t.Fatalf("server-pushed event frame broke Call: %v", err)
	}
	if asInt(resp["count"]) != 7 {
		t.Fatalf("count = %v, want 7", resp["count"])
	}

	// MessagePack nil (0xc0) top-level frame must close socket and return *ConnectionError.
	nilConn, _ := scriptedConnectionWithBodies(t, []byte{0xc0})
	_, err = nilConn.Call(map[string]any{"cmd": "Ping"})
	var connErr *ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("nil top-level frame error = %T (%v), want *ConnectionError", err, err)
	}
	if nilConn.IsConnected() {
		t.Fatal("nil top-level frame must close socket")
	}
}

func TestAuditRegressionWaitForJobPropagatesNonNotFoundGetStateError(t *testing.T) {
	waitReply, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "completed": false})
	stateReply, _ := encodeFrame(map[string]any{"ok": false, "reqId": "go-2", "error": "Internal server error"})
	conn, _ := scriptedConnectionWithBodies(t, waitReply, stateReply)
	queue := NewQueueWithConnection("wait-err", conn)
	_, err := queue.WaitForJob("j1", 100)
	var cmdErr *CommandError
	if !errors.As(err, &cmdErr) {
		t.Fatalf("WaitForJob swallowed GetState error: got %T (%v), want *CommandError", err, err)
	}
}

func TestAuditRegressionToIDStringAndResponseShapeValidation(t *testing.T) {
	if got := toIDString(nil); got != "" {
		t.Fatalf("toIDString(nil) = %q, want empty string", got)
	}
	if got := toIDString(math.NaN()); got != "" {
		t.Fatalf("toIDString(NaN) = %q, want empty string", got)
	}
	if got := toIDString(math.Inf(1)); got != "" {
		t.Fatalf("toIDString(+Inf) = %q, want empty string", got)
	}
	if got := toIDString(1e30); strings.HasPrefix(got, "-") {
		t.Fatalf("toIDString(1e30) overflowed int64: %q", got)
	}

	// GetJob missing job payload must error.
	conn1, _ := scriptedConnection(t)
	if job, err := NewQueueWithConnection("q", conn1).GetJob("1"); err == nil || job != nil {
		t.Fatalf("GetJob with missing job payload = (%v, %v), want error", job, err)
	}
	// GetJobByCustomID missing job payload must error.
	conn2, _ := scriptedConnection(t)
	if job, err := NewQueueWithConnection("q", conn2).GetJobByCustomID("c1"); err == nil || job != nil {
		t.Fatalf("GetJobByCustomID with missing job payload = (%v, %v), want error", job, err)
	}
	// Add missing id must error.
	conn3, _ := scriptedConnection(t)
	if job, err := NewQueueWithConnection("q", conn3).Add("t", nil, nil); err == nil || job != nil {
		t.Fatalf("Add with missing id = (%v, %v), want error", job, err)
	}
	// AddBulk mismatched ids length must error.
	shortBulk, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "ids": []any{"only-one"}})
	conn4, _ := scriptedConnectionWithBodies(t, shortBulk)
	if ids, err := NewQueueWithConnection("q", conn4).AddBulk([]BulkEntry{
		{Name: "a"}, {Name: "b"},
	}); err == nil || ids != nil {
		t.Fatalf("AddBulk with mismatched ids = (%v, %v), want error", ids, err)
	}
}

func TestAuditRegressionMoveJobToFailedGuardsNilAndValidatesOutcome(t *testing.T) {
	conn1, _ := scriptedConnection(t)
	q1 := NewQueueWithConnection("mtf-nil", conn1)
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("MoveJobToFailed(nil) panicked: %v", r)
			}
		}()
		if err := q1.MoveJobToFailed("j1", nil, "tok"); err == nil {
			t.Fatal("MoveJobToFailed(nil) must return an error")
		}
	}()

	badOutcome, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "data": "malformed"})
	conn2, _ := scriptedConnectionWithBodies(t, badOutcome)
	q2 := NewQueueWithConnection("mtf-bad", conn2)
	if err := q2.MoveJobToFailed("j1", errors.New("boom"), "tok"); err == nil {
		t.Fatal("MoveJobToFailed must validate terminalOutcomeApplied(response)")
	}
}

func TestAuditRegressionQueueRemoveProbesGetStateOnLegacyRefusal(t *testing.T) {
	cancelReply, _ := encodeFrame(map[string]any{"ok": false, "reqId": "go-1", "error": "Job not found or cannot be cancelled"})
	stateActive, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-2", "state": "active"})
	conn, _ := scriptedConnectionWithBodies(t, cancelReply, stateActive)
	removed, err := NewQueueWithConnection("rm-legacy", conn).Remove("j1")
	if err == nil || removed {
		t.Fatalf("legacy active refusal returned (%v, %v), want error", removed, err)
	}

	cancelReply2, _ := encodeFrame(map[string]any{"ok": false, "reqId": "go-1", "error": "Job not found or cannot be cancelled"})
	stateUnknown, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-2", "state": "unknown"})
	conn2, _ := scriptedConnectionWithBodies(t, cancelReply2, stateUnknown)
	removed2, err2 := NewQueueWithConnection("rm-missing", conn2).Remove("j2")
	if err2 != nil || removed2 {
		t.Fatalf("missing job returned (%v, %v), want (false, nil)", removed2, err2)
	}
}

func TestAuditRegressionAddWebhookScopesToQueue(t *testing.T) {
	reply, _ := encodeFrame(map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"webhookId": "wh-1"}})
	conn, socket := scriptedConnectionWithBodies(t, reply)
	q := NewQueueWithConnection("orders", conn)
	if _, err := q.AddWebhook("https://example.com/hook", []string{"job.completed"}); err != nil {
		t.Fatal(err)
	}
	written := decodeWrittenCommand(t, socket)
	if written["queue"] != "orders" {
		t.Fatalf("AddWebhook must scope to queue %q, got %#v", "orders", written["queue"])
	}
}

type writeTimeoutConn struct{ scriptedConn }

type fakeTimeoutErr struct{}

func (fakeTimeoutErr) Error() string   { return "i/o timeout" }
func (fakeTimeoutErr) Timeout() bool   { return true }
func (fakeTimeoutErr) Temporary() bool { return true }

func (c *writeTimeoutConn) Write([]byte) (int, error) { return 0, fakeTimeoutErr{} }

func TestAuditRegressionJsSafeEmptySliceWriteTimeoutAndNoTelemetryAlloc(t *testing.T) {
	// Empty sub-slice shares backing pointer with outer slice; must NOT false-positive as a cycle.
	outer := make([]any, 1)
	outer[0] = outer[:0]
	if _, err := jsSafe(outer); err != nil {
		t.Fatalf("empty sub-slice triggered false cycle error: %v", err)
	}

	// Write timeout must classify as *CommandTimeoutError and emit "timeout" telemetry.
	recorder := &telemetryRecorder{}
	conn := &Connection{
		opts:         Options{OnEvent: recorder.record}.withDefaults(),
		conn:         &writeTimeoutConn{},
		hasConnected: true,
	}
	conn.connected.Store(true)
	conn.generation.Store(0)
	_, err := conn.Call(map[string]any{"cmd": "Ping"})
	var timeoutErr *CommandTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("write timeout returned %T (%v), want *CommandTimeoutError", err, err)
	}
	if !recorder.has("timeout") {
		t.Fatal("write timeout did not emit timeout telemetry")
	}

	// When OnEvent == nil, queueEventLocked must not allocate pendingEvents.
	noTel, _ := scriptedConnection(t)
	noTel.mu.Lock()
	noTel.queueEventLocked("command", "Ping", time.Millisecond, nil)
	nPending := len(noTel.pendingEvents)
	noTel.mu.Unlock()
	if nPending != 0 {
		t.Fatalf("pendingEvents allocated %d entries with OnEvent == nil", nPending)
	}
}
