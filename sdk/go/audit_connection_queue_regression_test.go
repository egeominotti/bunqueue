package bunqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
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

func TestAuditRegressionFailedAuthDoesNotAdvanceGenerationOrEmitConnectedOrLeakSocket(t *testing.T) {
	authSrv := newTestServer(map[string]string{"AUTH_TOKENS": "audit-valid-secret"})
	if err := authSrv.start(); err != nil {
		t.Fatalf("auth server start failed: %v", err)
	}
	t.Cleanup(authSrv.stop)

	recorder := &telemetryRecorder{}
	conn := NewConnection(Options{
		Host: "127.0.0.1", Port: authSrv.port, Token: "wrong", OnEvent: recorder.record,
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
		Host: "127.0.0.1", Port: authSrv.port, Token: strings.Repeat("a", MaxFrameSize+16),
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
		proxy := startRealTCPProxy(t, shared.port, nil, nil)
		queue := NewQueue(uniqueName("nil-push"), Options{Host: "127.0.0.1", Port: proxy.port})
		t.Cleanup(func() {
			_ = queue.Obliterate()
			queue.Close()
		})
		if _, err := queue.Add("task", nil, nil); err != nil {
			t.Fatal(err)
		}
		var written map[string]any
		for _, cmd := range proxy.Commands() {
			if asString(cmd["cmd"]) == "PUSH" {
				written = cmd
				break
			}
		}
		if val, present := written["data"]; !present || val != nil {
			t.Fatalf("PUSH stripped explicit nil data: present=%v val=%#v cmd=%#v", present, val, written)
		}
	})

	t.Run("Cron preserves explicit nil data", func(t *testing.T) {
		proxy := startRealTCPProxy(t, shared.port, nil, nil)
		schedID := uniqueName("nil-cron-s1")
		queue := NewQueue(uniqueName("nil-cron"), Options{Host: "127.0.0.1", Port: proxy.port})
		t.Cleanup(func() {
			_ = queue.RemoveJobScheduler(schedID)
			_ = queue.Obliterate()
			queue.Close()
		})
		if err := queue.UpsertJobScheduler(schedID, SchedulerRepeat{Pattern: "0 9 * * *"}, SchedulerTemplate{Data: nil}); err != nil {
			t.Fatal(err)
		}
		var written map[string]any
		for _, cmd := range proxy.Commands() {
			if asString(cmd["cmd"]) == "Cron" {
				written = cmd
				break
			}
		}
		if val, present := written["data"]; !present || val != nil {
			t.Fatalf("Cron stripped explicit nil data: present=%v val=%#v cmd=%#v", present, val, written)
		}
	})

	t.Run("Update preserves explicit nil data", func(t *testing.T) {
		proxy := startRealTCPProxy(t, shared.port, nil, nil)
		queue := NewQueue(uniqueName("nil-update"), Options{Host: "127.0.0.1", Port: proxy.port})
		t.Cleanup(func() {
			_ = queue.Obliterate()
			queue.Close()
		})
		added, err := queue.Add("upd", map[string]any{"a": 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := queue.UpdateJobData(added.ID(), nil); err != nil {
			t.Fatal(err)
		}
		var written map[string]any
		for _, cmd := range proxy.Commands() {
			if asString(cmd["cmd"]) == "Update" {
				written = cmd
				break
			}
		}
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
	conn := NewConnection(Options{Host: "127.0.0.1", Port: shared.port})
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
	proxy := startRealTCPProxy(t, shared.port, nil, nil)
	queue := NewQueue(uniqueName("sched-val"), Options{Host: "127.0.0.1", Port: proxy.port})
	defer queue.Close()
	if err := queue.UpsertJobScheduler("s1", SchedulerRepeat{EveryMs: -100}, SchedulerTemplate{}); err == nil {
		t.Fatal("negative repeat.EveryMs must return an error")
	}
	if err := queue.UpsertJobScheduler("s2", SchedulerRepeat{Pattern: "0 9 * * *"}, SchedulerTemplate{
		Opts: JobOptions{"unknownSchedulerOpt": true},
	}); err == nil {
		t.Fatal("unrecognized scheduler template.Opts key must return an error")
	}
	if len(proxy.Commands()) != 0 {
		t.Fatalf("invalid UpsertJobScheduler sent %d commands, want 0", len(proxy.Commands()))
	}
}

func TestAuditRegressionConnectionSkipsServerEventFramesAndRejectsNilFrame(t *testing.T) {
	direct := testQueue(t, "event-skip")
	if _, err := direct.AddBulk([]BulkEntry{{Name: "a"}, {Name: "b"}}); err != nil {
		t.Fatal(err)
	}
	eventBody, err := encodeFrame(map[string]any{"type": "event", "event": map[string]any{"eventType": "completed"}})
	if err != nil {
		t.Fatal(err)
	}
	eventProxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		replyBody, err := encodeFrame(resp)
		if err != nil {
			return proxyAction{kind: proxyForward}
		}
		var combined bytes.Buffer
		combined.Write(encodeRawFrame(t, eventBody))
		combined.Write(encodeRawFrame(t, replyBody))
		return proxyAction{kind: proxyRawBytes, rawBytes: combined.Bytes()}
	})
	conn := NewConnection(Options{Host: "127.0.0.1", Port: eventProxy.port})
	defer conn.Close()
	resp, err := conn.Call(map[string]any{"cmd": "Count", "queue": direct.Name})
	if err != nil {
		t.Fatalf("server-pushed event frame broke Call: %v", err)
	}
	if asInt(resp["count"]) != 2 {
		t.Fatalf("count = %v, want 2", resp["count"])
	}

	// MessagePack nil (0xc0) top-level frame must close socket and return *ConnectionError.
	nilProxy := startRealTCPProxy(t, shared.port, nil, func(map[string]any) proxyAction {
		return proxyAction{kind: proxyRawBytes, rawBytes: encodeRawFrame(t, []byte{0xc0})}
	})
	nilConn := NewConnection(Options{Host: "127.0.0.1", Port: nilProxy.port})
	defer nilConn.Close()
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
	direct := testQueue(t, "wait-err")
	job, err := direct.Add("pending", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "GetState" {
			return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Internal server error"}}
		}
		return proxyAction{kind: proxyForward}
	}, nil)
	queue := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: proxy.port})
	defer queue.Close()
	_, err = queue.WaitForJob(job.ID(), 50)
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

	direct := testQueue(t, "shape-val")
	j1, err := direct.Add("j1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	customID := uniqueName("custom-shape")
	if _, err := direct.Add("j2", nil, JobOptions{"jobId": customID}); err != nil {
		t.Fatal(err)
	}

	stripFieldProxy := func(field string) *realTCPProxy {
		return startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
			mutated := make(map[string]any, len(resp))
			for k, v := range resp {
				if k != field {
					mutated[k] = v
				}
			}
			return proxyAction{kind: proxyReply, reply: mutated}
		})
	}

	// GetJob missing job payload must error.
	p1 := stripFieldProxy("job")
	q1 := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: p1.port})
	defer q1.Close()
	if job, err := q1.GetJob(j1.ID()); err == nil || job != nil {
		t.Fatalf("GetJob with missing job payload = (%v, %v), want error", job, err)
	}

	// GetJobByCustomID missing job payload must error.
	p2 := stripFieldProxy("job")
	q2 := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: p2.port})
	defer q2.Close()
	if job, err := q2.GetJobByCustomID(customID); err == nil || job != nil {
		t.Fatalf("GetJobByCustomID with missing job payload = (%v, %v), want error", job, err)
	}

	// Add missing id must error.
	p3 := stripFieldProxy("id")
	q3 := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: p3.port})
	defer q3.Close()
	if job, err := q3.Add("t", nil, nil); err == nil || job != nil {
		t.Fatalf("Add with missing id = (%v, %v), want error", job, err)
	}

	// AddBulk mismatched ids length must error.
	p4 := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		mutated := make(map[string]any, len(resp))
		for k, v := range resp {
			mutated[k] = v
		}
		mutated["ids"] = []any{"only-one"}
		return proxyAction{kind: proxyReply, reply: mutated}
	})
	q4 := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: p4.port})
	defer q4.Close()
	if ids, err := q4.AddBulk([]BulkEntry{
		{Name: "a"}, {Name: "b"},
	}); err == nil || ids != nil {
		t.Fatalf("AddBulk with mismatched ids = (%v, %v), want error", ids, err)
	}
}

func TestAuditRegressionMoveJobToFailedGuardsNilAndValidatesOutcome(t *testing.T) {
	q1 := testQueue(t, "mtf-nil")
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

	direct := testQueue(t, "mtf-bad")
	jobID, tok := pullActiveLease(t, direct, "fail-me")
	proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		mutated := make(map[string]any, len(resp)+1)
		for k, v := range resp {
			mutated[k] = v
		}
		mutated["data"] = "malformed"
		return proxyAction{kind: proxyReply, reply: mutated}
	})
	q2 := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: proxy.port})
	defer q2.Close()
	if err := q2.MoveJobToFailed(jobID, errors.New("boom"), tok); err == nil {
		t.Fatal("MoveJobToFailed must validate terminalOutcomeApplied(response)")
	}
}

func TestAuditRegressionQueueRemoveProbesGetStateOnLegacyRefusal(t *testing.T) {
	direct := testQueue(t, "rm-legacy")
	activeID, _ := pullActiveLease(t, direct, "active-job")

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "Cancel" {
			return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Job not found or cannot be cancelled"}}
		}
		return proxyAction{kind: proxyForward}
	}, nil)
	q := NewQueue(direct.Name, Options{Host: "127.0.0.1", Port: proxy.port})
	defer q.Close()

	removed, err := q.Remove(activeID)
	if err == nil || removed {
		t.Fatalf("legacy active refusal returned (%v, %v), want error", removed, err)
	}

	removed2, err2 := q.Remove("does-not-exist-legacy")
	if err2 != nil || removed2 {
		t.Fatalf("missing job returned (%v, %v), want (false, nil)", removed2, err2)
	}
}

func TestAuditRegressionAddWebhookScopesToQueue(t *testing.T) {
	proxy := startRealTCPProxy(t, shared.port, nil, nil)
	qName := uniqueName("orders")
	q := NewQueue(qName, Options{Host: "127.0.0.1", Port: proxy.port})
	whID, err := q.AddWebhook("https://example.com/hook", []string{"job.completed"})
	if err != nil {
		q.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if whID != "" {
			_ = q.RemoveWebhook(whID)
		}
		q.Close()
	})
	var written map[string]any
	for _, cmd := range proxy.Commands() {
		if asString(cmd["cmd"]) == "AddWebhook" {
			written = cmd
			break
		}
	}
	if written == nil || written["queue"] != qName {
		t.Fatalf("AddWebhook must scope to queue %q, got %#v", qName, written)
	}
}

type writeTimeoutConn struct{ net.Conn }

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
	raw, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", shared.port), 5*time.Second)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	recorder := &telemetryRecorder{}
	conn := NewConnection(Options{Host: "127.0.0.1", Port: shared.port, OnEvent: recorder.record})
	timeoutSock := &writeTimeoutConn{Conn: raw}
	conn.conn = timeoutSock
	conn.activeConn = timeoutSock
	conn.hasConnected = true
	conn.connected.Store(true)
	conn.generation.Store(0)
	defer conn.Close()

	_, err = conn.Call(map[string]any{"cmd": "Ping"})
	var timeoutErr *CommandTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("write timeout returned %T (%v), want *CommandTimeoutError", err, err)
	}
	if !recorder.has("timeout") {
		t.Fatal("write timeout did not emit timeout telemetry")
	}

	// When OnEvent == nil, queueEventLocked must not allocate pendingEvents.
	noTel := NewConnection(Options{Host: "127.0.0.1", Port: shared.port})
	defer noTel.Close()
	noTel.mu.Lock()
	noTel.queueEventLocked("command", "Ping", time.Millisecond, nil)
	nPending := len(noTel.pendingEvents)
	noTel.mu.Unlock()
	if nPending != 0 {
		t.Fatalf("pendingEvents allocated %d entries with OnEvent == nil", nPending)
	}
}
