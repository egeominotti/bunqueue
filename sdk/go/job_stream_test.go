package bunqueue

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func writeFakeFrame(conn net.Conn, payload map[string]any) error {
	encoded, err := encodeFrame(payload)
	if err != nil {
		return err
	}
	frame := make([]byte, 4+len(encoded))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(encoded)))
	copy(frame[4:], encoded)
	_, err = conn.Write(frame)
	return err
}

func TestJobStreamValidationZeroIO(t *testing.T) {
	var frames atomic.Int64
	broker := startFakeBroker(t, func(_ int64, _ map[string]any, _ net.Conn) (map[string]any, bool) {
		frames.Add(1)
		return map[string]any{"ok": true, "data": map[string]any{}}, false
	})
	conn := NewConnection(Options{Host: "127.0.0.1", Port: broker.port})
	defer conn.Close()
	job := newJob(map[string]any{"id": "job-1"}, conn, "tok-1")

	t.Run("rejects nil job, missing connection, and invalid job id", func(t *testing.T) {
		var nilJob *Job
		if _, err := nilJob.Stream("x"); err == nil {
			t.Fatal("nil job Stream() succeeded, want error")
		}
		if _, err := (&Job{Raw: map[string]any{"id": "j1"}}).Stream("x"); err == nil {
			t.Fatal("nil connection Stream() succeeded, want error")
		}
		if _, err := newJob(map[string]any{"id": ""}, conn, "").Stream("x"); err == nil {
			t.Fatal("empty id Stream() succeeded, want error")
		}
		if _, err := newJob(map[string]any{"id": strings.Repeat("a", 257)}, conn, "").Stream("x"); err == nil {
			t.Fatal("257-char id Stream() succeeded, want error")
		}
	})

	t.Run("rejects invalid event names before wire I/O", func(t *testing.T) {
		invalidEvents := []struct {
			name string
			ev   string
		}{
			{"empty string", ""},
			{"spaces only", "   \t  "},
			{"too long ascii", strings.Repeat("e", 65)},
			{"too long utf16 surrogate pairs", strings.Repeat("🚀", 33)},
			{"contains CR", "tok\ren"},
			{"trailing CR", "token\r"},
			{"contains LF", "tok\nen"},
			{"trailing LF", "token\n"},
			{"leading LF", "\ntoken"},
			{"contains NUL", "tok\x00en"},
			{"reserved done", "done"},
			{"reserved done with spaces", "  done  "},
		}
		for _, tc := range invalidEvents {
			if _, err := job.Stream("hello", tc.ev); err == nil {
				t.Fatalf("invalid event %s (%q) was accepted", tc.name, tc.ev)
			}
		}
		if _, err := job.Stream("hello", "a", "b"); err == nil {
			t.Fatal("multiple event names were accepted")
		}
	})

	t.Run("rejects non-JSON-marshalable or oversized payloads before wire I/O", func(t *testing.T) {
		cyclic := map[string]any{}
		cyclic["self"] = cyclic
		invalidPayloads := []struct {
			name string
			data any
		}{
			{"NaN", math.NaN()},
			{"+Inf", math.Inf(1)},
			{"-Inf", math.Inf(-1)},
			{"func", func() {}},
			{"chan", make(chan int)},
			{"cyclic map", cyclic},
			{"ascii 65537 json bytes", strings.Repeat("a", 65535)},
			{"utf8 65538 json bytes", strings.Repeat("é", 32768)},
		}
		for _, tc := range invalidPayloads {
			if _, err := job.Stream(tc.data); err == nil {
				t.Fatalf("invalid payload %s was accepted", tc.name)
			}
		}
	})

	t.Run("GetJobStream and StreamJob reject invalid inputs before wire I/O", func(t *testing.T) {
		queue := NewQueueWithConnection("stream-val", conn)
		var nilQueue *Queue
		if _, err := nilQueue.GetJobStream("j1"); err == nil {
			t.Fatal("nil queue GetJobStream succeeded")
		}
		if _, err := queue.GetJobStream(""); err == nil {
			t.Fatal("empty jobID GetJobStream succeeded")
		}
		if _, err := queue.GetJobStream(strings.Repeat("x", 257)); err == nil {
			t.Fatal("overlong jobID GetJobStream succeeded")
		}
		if _, err := queue.GetJobStream("j1", GetJobStreamOptions{AfterSeq: -1}); err == nil {
			t.Fatal("negative AfterSeq GetJobStream succeeded")
		}
		if _, err := queue.GetJobStream("j1", GetJobStreamOptions{Limit: -1}); err == nil {
			t.Fatal("negative Limit GetJobStream succeeded")
		}
		if _, err := queue.GetJobStream("j1", GetJobStreamOptions{}, GetJobStreamOptions{}); err == nil {
			t.Fatal("multiple opts GetJobStream succeeded")
		}

		checkStreamJobErr := func(label string, ctx context.Context, q *Queue, id string, opts ...StreamJobOptions) {
			t.Helper()
			evCh, errCh := q.StreamJob(ctx, id, opts...)
			for ev := range evCh {
				t.Fatalf("%s: unexpected event %+v", label, ev)
			}
			if err := <-errCh; err == nil {
				t.Fatalf("%s: expected error, got nil", label)
			}
		}
		checkStreamJobErr("nil queue", context.Background(), nilQueue, "j1")
		checkStreamJobErr("empty jobID", context.Background(), queue, "")
		checkStreamJobErr("overlong jobID", context.Background(), queue, strings.Repeat("x", 257))
		checkStreamJobErr("negative AfterSeq", context.Background(), queue, "j1", StreamJobOptions{AfterSeq: -1})
		checkStreamJobErr("multiple opts", context.Background(), queue, "j1", StreamJobOptions{}, StreamJobOptions{})

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		evCh, errCh := queue.StreamJob(canceledCtx, "j1")
		for ev := range evCh {
			t.Fatalf("canceled ctx: unexpected event %+v", ev)
		}
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
		}
	})

	if got := frames.Load(); got != 0 {
		t.Fatalf("validation failures sent %d wire frames, want 0", got)
	}
}

func TestJobStreamAndGetJobStreamWireProtocol(t *testing.T) {
	var mu sync.Mutex
	var cmds []map[string]any
	var seq atomic.Int64

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		mu.Lock()
		cmds = append(cmds, cmd)
		mu.Unlock()
		switch asString(cmd["cmd"]) {
		case "StreamChunk":
			s := seq.Add(1)
			return map[string]any{
				"ok": true,
				"data": map[string]any{
					"seq":       s,
					"event":     asString(cmd["event"]),
					"timestamp": int64(1700000000000) + s,
				},
			}, false
		case "GetJobStream":
			if asString(cmd["id"]) == "empty-job" {
				return map[string]any{
					"ok": true,
					"data": map[string]any{
						"chunks":    []any{},
						"closed":    false,
						"state":     "active",
						"truncated": false,
					},
				}, false
			}
			return map[string]any{
				"ok": true,
				"data": map[string]any{
					"chunks": []any{
						map[string]any{"seq": 2, "event": "token", "data": "world", "timestamp": float64(1700000000002)},
					},
					"closed":    true,
					"state":     "completed",
					"result":    "Hello world",
					"truncated": true,
				},
			}, false
		default:
			return map[string]any{"ok": true}, false
		}
	})

	queue := NewQueue("stream-wire", Options{Host: "127.0.0.1", Port: broker.port})
	defer queue.Close()

	// Job with token: default event, explicit trimmed event, nil payload, boundary payloads (including < > &)
	jobWithTok := newJob(map[string]any{"id": "j-tok"}, queue.Connection, "lease-abc")
	r1, err := jobWithTok.Stream("hello")
	if err != nil {
		t.Fatalf("Stream default failed: %v", err)
	}
	if r1.Seq != 1 || r1.Event != "chunk" || r1.Timestamp != 1700000000001 {
		t.Fatalf("r1 = %+v, want seq=1 event=chunk ts=1700000000001", r1)
	}

	r2, err := jobWithTok.Stream(nil, "  token  ")
	if err != nil {
		t.Fatalf("Stream nil payload failed: %v", err)
	}
	if r2.Seq != 2 || r2.Event != "token" {
		t.Fatalf("r2 = %+v, want seq=2 event=token", r2)
	}

	// Exact 65536-byte JSON string containing HTML chars (<>&) must NOT be rejected by HTML escaping.
	exactHTML := "<tag>&" + strings.Repeat("a", 65534-6)
	if _, err := jobWithTok.Stream(exactHTML, strings.Repeat("🚀", 32)); err != nil {
		t.Fatalf("exact 65536-byte HTML payload + 64 UTF-16 event rejected: %v", err)
	}

	// Job without token must omit "token" key on wire.
	jobNoTok := newJob(map[string]any{"id": "j-notok"}, queue.Connection, "")
	if _, err := jobNoTok.Stream(map[string]any{"n": 1}); err != nil {
		t.Fatalf("Stream without token failed: %v", err)
	}

	// GetJobStream default (omits limit) and with AfterSeq + Limit
	emptySnap, err := queue.GetJobStream("empty-job")
	if err != nil {
		t.Fatalf("GetJobStream empty failed: %v", err)
	}
	if emptySnap.Chunks == nil || len(emptySnap.Chunks) != 0 || emptySnap.Closed || emptySnap.State != "active" {
		t.Fatalf("emptySnap = %+v, want non-nil empty Chunks, Closed=false, State=active", emptySnap)
	}

	snap, err := queue.GetJobStream("j-tok", GetJobStreamOptions{AfterSeq: 1, Limit: 25})
	if err != nil {
		t.Fatalf("GetJobStream replay failed: %v", err)
	}
	if !snap.Closed || snap.State != "completed" || snap.Result != "Hello world" || !snap.Truncated {
		t.Fatalf("snap = %+v", snap)
	}
	if len(snap.Chunks) != 1 || snap.Chunks[0].Seq != 2 || snap.Chunks[0].Event != "token" || snap.Chunks[0].Data != "world" || snap.Chunks[0].Timestamp != 1700000000002 {
		t.Fatalf("snap.Chunks = %+v", snap.Chunks)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(cmds) != 6 {
		t.Fatalf("captured %d commands, want 6", len(cmds))
	}
	// Check explicit nil data preserved and token forwarded
	if _, hasData := cmds[1]["data"]; !hasData || cmds[1]["data"] != nil {
		t.Fatalf("cmds[1] must preserve explicit nil data, got %#v", cmds[1])
	}
	if asString(cmds[1]["token"]) != "lease-abc" || asString(cmds[1]["event"]) != "token" {
		t.Fatalf("cmds[1] token/event mismatch: %#v", cmds[1])
	}
	// Check empty token omitted
	if _, hasTok := cmds[3]["token"]; hasTok {
		t.Fatalf("cmds[3] must omit empty token, got %#v", cmds[3]["token"])
	}
	// Check GetJobStream omits limit when 0 and sends limit when > 0
	if _, hasLimit := cmds[4]["limit"]; hasLimit {
		t.Fatalf("cmds[4] must omit limit=0, got %#v", cmds[4])
	}
	if asInt(cmds[4]["afterSeq"]) != 0 {
		t.Fatalf("cmds[4] afterSeq = %#v, want 0", cmds[4]["afterSeq"])
	}
	if asInt(cmds[5]["afterSeq"]) != 1 || asInt(cmds[5]["limit"]) != 25 {
		t.Fatalf("cmds[5] afterSeq/limit = (%v, %v), want (1, 25)", cmds[5]["afterSeq"], cmds[5]["limit"])
	}
}

func TestQueueStreamJobWireMonotonicAuthCancelAndErrors(t *testing.T) {
	t.Run("monotonic dedup, early frames before ACK, auth, and best-effort UnsubscribeJobStream", func(t *testing.T) {
		var mu sync.Mutex
		var sawAuth, sawSub, sawUnsub bool
		var subAfterSeq int

		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, conn net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "Auth":
				mu.Lock()
				sawAuth = asString(cmd["token"]) == "secret-tok"
				mu.Unlock()
				return map[string]any{"ok": true}, false
			case "SubscribeJobStream":
				mu.Lock()
				sawSub = true
				subAfterSeq = asInt(cmd["afterSeq"])
				mu.Unlock()
				// Send an early chunk frame BEFORE the SubscribeJobStream ACK!
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "job-42",
					"chunk": map[string]any{"seq": 2, "event": "token", "data": "two", "timestamp": int64(200)},
				})
				// Send the ACK
				_ = writeFakeFrame(conn, map[string]any{
					"ok":    true,
					"reqId": cmd["reqId"],
					"data":  map[string]any{"subscribed": true, "id": "job-42", "closed": false},
				})
				// Send noise: unrelated event, wrong jobId, duplicate seq=2, out-of-order seq=1, valid seq=3, then streamEnd
				_ = writeFakeFrame(conn, map[string]any{"type": "event", "eventType": "progress"})
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "other-job",
					"chunk": map[string]any{"seq": 99, "event": "token", "data": "wrong", "timestamp": int64(999)},
				})
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "job-42",
					"chunk": map[string]any{"seq": 2, "event": "token", "data": "dup", "timestamp": int64(201)},
				})
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "job-42",
					"chunk": map[string]any{"seq": 1, "event": "token", "data": "old", "timestamp": int64(100)},
				})
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "job-42",
					"chunk": map[string]any{"seq": 3, "event": "token", "data": "three", "timestamp": int64(300)},
				})
				_ = writeFakeFrame(conn, map[string]any{
					"type":      "streamEnd",
					"jobId":     "job-42",
					"state":     "completed",
					"result":    "done-val",
					"truncated": true,
				})
				return nil, false
			case "UnsubscribeJobStream":
				mu.Lock()
				sawUnsub = asString(cmd["id"]) == "job-42"
				mu.Unlock()
				return map[string]any{"ok": true}, false
			default:
				return map[string]any{"ok": true}, false
			}
		})

		queue := NewQueue("stream-sub", Options{Host: "127.0.0.1", Port: broker.port, Token: "secret-tok"})
		defer queue.Close()

		eventsCh, errCh := queue.StreamJob(context.Background(), "job-42", StreamJobOptions{AfterSeq: 1})
		var events []JobStreamEvent
		for ev := range eventsCh {
			events = append(events, ev)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("StreamJob error = %v, want nil", err)
		}
		if len(events) != 3 {
			t.Fatalf("got %d events (%+v), want 3", len(events), events)
		}
		if events[0].Type != "chunk" || events[0].Seq != 2 || events[0].Data != "two" {
			t.Fatalf("events[0] = %+v", events[0])
		}
		if events[1].Type != "chunk" || events[1].Seq != 3 || events[1].Data != "three" {
			t.Fatalf("events[1] = %+v", events[1])
		}
		if events[2].Type != "done" || events[2].JobID != "job-42" || events[2].State != "completed" || events[2].Result != "done-val" || !events[2].Truncated {
			t.Fatalf("events[2] = %+v", events[2])
		}

		mu.Lock()
		defer mu.Unlock()
		if !sawAuth || !sawSub || subAfterSeq != 1 || sawUnsub {
			t.Fatalf("auth=%v sub=%v afterSeq=%d unsub=%v (want false after streamEnd)", sawAuth, sawSub, subAfterSeq, sawUnsub)
		}
	})

	t.Run("context cancel unblocks live read, sends UnsubscribeJobStream, and closes socket", func(t *testing.T) {
		unsubCh := make(chan string, 1)
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, conn net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "SubscribeJobStream":
				_ = writeFakeFrame(conn, map[string]any{
					"ok":    true,
					"reqId": cmd["reqId"],
					"data":  map[string]any{"subscribed": true, "id": "job-live", "closed": false},
				})
				_ = writeFakeFrame(conn, map[string]any{
					"type":  "stream",
					"jobId": "job-live",
					"chunk": map[string]any{"seq": 1, "event": "token", "data": "first", "timestamp": int64(10)},
				})
				return nil, false
			case "UnsubscribeJobStream":
				select {
				case unsubCh <- asString(cmd["id"]):
				default:
				}
				return map[string]any{"ok": true}, false
			default:
				return map[string]any{"ok": true}, false
			}
		})

		queue := NewQueue("stream-cancel", Options{Host: "127.0.0.1", Port: broker.port})
		defer queue.Close()

		ctx, cancel := context.WithCancel(context.Background())
		eventsCh, errCh := queue.StreamJob(ctx, "job-live")
		first, ok := <-eventsCh
		if !ok || first.Type != "chunk" || first.Seq != 1 || first.Data != "first" {
			t.Fatalf("first event = (%+v, %v)", first, ok)
		}

		cancel()
		for range eventsCh {
		}
		err := <-errCh
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel err = %v, want context.Canceled", err)
		}
		select {
		case gotID := <-unsubCh:
			if gotID != "job-live" {
				t.Fatalf("UnsubscribeJobStream id = %q, want job-live", gotID)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("broker did not receive UnsubscribeJobStream on context cancel")
		}
	})

	t.Run("context cancel during full event channel backpressure exits without deadlock", func(t *testing.T) {
		unsubCh := make(chan string, 1)
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, conn net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "SubscribeJobStream":
				_ = writeFakeFrame(conn, map[string]any{
					"ok":    true,
					"reqId": cmd["reqId"],
					"data":  map[string]any{"subscribed": true, "id": "job-burst", "closed": false},
				})
				for i := 1; i <= 64; i++ {
					_ = writeFakeFrame(conn, map[string]any{
						"type":  "stream",
						"jobId": "job-burst",
						"chunk": map[string]any{"seq": i, "event": "token", "data": i, "timestamp": int64(i)},
					})
				}
				return nil, false
			case "UnsubscribeJobStream":
				select {
				case unsubCh <- asString(cmd["id"]):
				default:
				}
				return map[string]any{"ok": true}, false
			default:
				return map[string]any{"ok": true}, false
			}
		})

		queue := NewQueue("stream-backpressure", Options{Host: "127.0.0.1", Port: broker.port})
		defer queue.Close()

		ctx, cancel := context.WithCancel(context.Background())
		eventsCh, errCh := queue.StreamJob(ctx, "job-burst")
		ev, ok := <-eventsCh
		if !ok || ev.Seq != 1 {
			t.Fatalf("first burst event = (%+v, %v), want seq=1", ev, ok)
		}
		// Cancel without draining remaining buffered/blocked events.
		cancel()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("backpressure cancel err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("StreamJob deadlocked under backpressure cancel")
		}
		select {
		case gotID := <-unsubCh:
			if gotID != "job-burst" {
				t.Fatalf("UnsubscribeJobStream id = %q, want job-burst", gotID)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("broker did not receive UnsubscribeJobStream under backpressure cancel")
		}
	})

	t.Run("broker error on SubscribeJobStream and mid-stream EOF surface typed errors", func(t *testing.T) {
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, conn net.Conn) (map[string]any, bool) {
			if asString(cmd["cmd"]) == "SubscribeJobStream" {
				if asString(cmd["id"]) == "reject-me" {
					return map[string]any{"ok": false, "error": "Too many active job stream subscriptions"}, false
				}
				_ = writeFakeFrame(conn, map[string]any{
					"ok":    true,
					"reqId": cmd["reqId"],
					"data":  map[string]any{"subscribed": true, "id": asString(cmd["id"]), "closed": false},
				})
				// Close connection before streamEnd
				return nil, true
			}
			return map[string]any{"ok": true}, false
		})

		queue := NewQueue("stream-err", Options{Host: "127.0.0.1", Port: broker.port})
		defer queue.Close()

		ev1, err1 := queue.StreamJob(context.Background(), "reject-me")
		for range ev1 {
			t.Fatal("unexpected event on rejected subscription")
		}
		var cmdErr *CommandError
		if err := <-err1; !errors.As(err, &cmdErr) {
			t.Fatalf("rejected subscribe err = %T(%v), want *CommandError", err, err)
		}

		ev2, err2 := queue.StreamJob(context.Background(), "eof-job")
		for range ev2 {
			t.Fatal("unexpected event on EOF")
		}
		var connErr *ConnectionError
		if err := <-err2; !errors.As(err, &connErr) {
			t.Fatalf("mid-stream EOF err = %T(%v), want *ConnectionError", err, err)
		}
	})
}

func TestJobStreamingLiveAndReplayE2E(t *testing.T) {
	if shared == nil {
		t.Skip("requires live broker (BUNQUEUE_TEST_UNIT_ONLY=1)")
	}

	t.Run("live streaming chunks, concurrent StreamJob, GetJobStream replay, and post-completion rejection", func(t *testing.T) {
		queue := testQueue(t, "stream-live")
		job, err := queue.Add("llm", map[string]any{"prompt": "hi"}, nil)
		if err != nil {
			t.Fatal(err)
		}

		releaseWorker := make(chan struct{})
		streamed := make(chan struct{})
		var receipts []*JobStreamReceipt
		var receiptsMu sync.Mutex

		worker := NewWorker(queue.Name, func(activeJob *Job) (any, error) {
			r1, err := activeJob.Stream("Hello", "token")
			if err != nil {
				return nil, err
			}
			r2, err := activeJob.Stream(" ", "token")
			if err != nil {
				return nil, err
			}
			close(streamed)
			<-releaseWorker
			r3, err := activeJob.Stream("world") // default event "chunk"
			if err != nil {
				return nil, err
			}
			receiptsMu.Lock()
			receipts = []*JobStreamReceipt{r1, r2, r3}
			receiptsMu.Unlock()
			return "Hello world", nil
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      1,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		startWorker(t, worker)

		// Wait until first 2 chunks are emitted while job is still active.
		select {
		case <-streamed:
		case <-time.After(10 * time.Second):
			t.Fatal("worker did not stream initial chunks in time")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		eventsCh, errCh := queue.StreamJob(ctx, job.ID(), StreamJobOptions{AfterSeq: 0})

		// Receive live/replayed chunk 1 & 2 while job is still active.
		var got []JobStreamEvent
		for len(got) < 2 {
			select {
			case ev, ok := <-eventsCh:
				if !ok {
					t.Fatalf("eventsCh closed early with err=%v got=%+v", <-errCh, got)
				}
				got = append(got, ev)
			case <-time.After(10 * time.Second):
				t.Fatalf("timed out waiting for initial live chunks, got %+v", got)
			}
		}

		// Allow worker to emit chunk 3 and complete.
		close(releaseWorker)
		for ev := range eventsCh {
			got = append(got, ev)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("StreamJob error: %v", err)
		}

		if len(got) != 4 {
			t.Fatalf("got %d events (%+v), want 4 (3 chunks + done)", len(got), got)
		}
		if got[0].Type != "chunk" || got[0].Seq != 1 || got[0].Event != "token" || got[0].Data != "Hello" {
			t.Fatalf("got[0] = %+v", got[0])
		}
		if got[1].Type != "chunk" || got[1].Seq != 2 || got[1].Event != "token" || got[1].Data != " " {
			t.Fatalf("got[1] = %+v", got[1])
		}
		if got[2].Type != "chunk" || got[2].Seq != 3 || got[2].Event != "chunk" || got[2].Data != "world" {
			t.Fatalf("got[2] = %+v", got[2])
		}
		if got[3].Type != "done" || got[3].JobID != job.ID() || got[3].State != "completed" || got[3].Result != "Hello world" {
			t.Fatalf("got[3] = %+v", got[3])
		}

		receiptsMu.Lock()
		if len(receipts) != 3 || receipts[0].Seq != 1 || receipts[1].Seq != 2 || receipts[2].Seq != 3 || receipts[2].Event != "chunk" {
			t.Fatalf("receipts = %+v", receipts)
		}
		receiptsMu.Unlock()

		// Replay via GetJobStream with AfterSeq + Limit
		snap, err := queue.GetJobStream(job.ID(), GetJobStreamOptions{AfterSeq: 1, Limit: 1})
		if err != nil {
			t.Fatalf("GetJobStream failed: %v", err)
		}
		if !snap.Closed || snap.State != "completed" || len(snap.Chunks) != 1 || snap.Chunks[0].Seq != 2 || snap.Chunks[0].Data != " " {
			t.Fatalf("GetJobStream(afterSeq=1, limit=1) = %+v", snap)
		}

		// Post-completion Stream must fail on the broker
		if _, err := job.Stream("late", "token"); err == nil {
			t.Fatal("post-completion job.Stream succeeded, want error")
		}
	})

	t.Run("failed job emits streamEnd with failed state and error", func(t *testing.T) {
		queue := testQueue(t, "stream-fail")
		job, err := queue.Add("failing", map[string]any{}, JobOptions{"attempts": 1})
		if err != nil {
			t.Fatal(err)
		}
		worker := NewWorker(queue.Name, func(activeJob *Job) (any, error) {
			if _, err := activeJob.Stream("partial", "token"); err != nil {
				return nil, err
			}
			return nil, NewUnrecoverableError("boom-stream")
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      1,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		worker.On("failed", func(...any) {})
		startWorker(t, worker)

		if !waitUntil(t, 10*time.Second, func() bool {
			s, _ := queue.GetState(job.ID())
			return s == "failed"
		}) {
			t.Fatal("job did not reach failed state")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		eventsCh, errCh := queue.StreamJob(ctx, job.ID())
		var events []JobStreamEvent
		for ev := range eventsCh {
			events = append(events, ev)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("StreamJob failed job error: %v", err)
		}
		if len(events) != 2 || events[0].Type != "chunk" || events[0].Data != "partial" {
			t.Fatalf("events = %+v", events)
		}
		if events[1].Type != "done" || events[1].State != "failed" || !strings.Contains(events[1].Error, "boom-stream") {
			t.Fatalf("done event = %+v, want state=failed error containing boom-stream", events[1])
		}
	})

	t.Run("StreamJob authenticates on token-protected broker and surfaces AuthError on bad token", func(t *testing.T) {
		authSrv := newTestServer(map[string]string{"AUTH_TOKENS": "stream-secret"})
		if err := authSrv.start(); err != nil {
			t.Fatalf("auth server start failed: %v", err)
		}
		defer authSrv.stop()

		qName := uniqueName("stream-auth")
		goodQueue := NewQueue(qName, Options{Host: "127.0.0.1", Port: authSrv.port, Token: "stream-secret"})
		defer goodQueue.Close()

		job, err := goodQueue.Add("auth-job", map[string]any{"x": 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		worker := NewWorker(qName, func(activeJob *Job) (any, error) {
			if _, err := activeJob.Stream("ok-token", "token"); err != nil {
				return nil, err
			}
			return "auth-done", nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             authSrv.port,
			Token:            "stream-secret",
			Concurrency:      1,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		startWorker(t, worker)

		if !waitUntil(t, 10*time.Second, func() bool {
			s, _ := goodQueue.GetState(job.ID())
			return s == "completed"
		}) {
			t.Fatal("auth job did not complete")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		eventsCh, errCh := goodQueue.StreamJob(ctx, job.ID())
		var events []JobStreamEvent
		for ev := range eventsCh {
			events = append(events, ev)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("authenticated StreamJob failed: %v", err)
		}
		if len(events) != 2 || events[0].Data != "ok-token" || events[1].Type != "done" || events[1].State != "completed" {
			t.Fatalf("authenticated events = %+v", events)
		}

		badQueue := NewQueue(qName, Options{Host: "127.0.0.1", Port: authSrv.port, Token: "wrong-secret"})
		defer badQueue.Close()
		badEv, badErr := badQueue.StreamJob(ctx, job.ID())
		for range badEv {
			t.Fatal("unexpected event with wrong auth token")
		}
		var authErr *AuthError
		if err := <-badErr; !errors.As(err, &authErr) {
			t.Fatalf("bad token StreamJob err = %T(%v), want *AuthError", err, err)
		}
	})
}
