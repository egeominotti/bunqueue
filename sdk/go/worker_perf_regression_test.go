package bunqueue

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerPollWakeupImmediateWithout20msSleep(t *testing.T) {
	const totalJobs = 40
	queue := testQueue(t, "fast-wake")
	entries := make([]BulkEntry, totalJobs)
	for i := range totalJobs {
		entries[i] = BulkEntry{Name: "fast", Data: i}
	}
	if _, err := queue.AddBulk(entries); err != nil {
		t.Fatal(err)
	}

	var completed atomic.Int64
	allDone := make(chan struct{})
	var doneOnce sync.Once
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		time.Sleep(100 * time.Microsecond)
		return "ok", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             shared.port,
		Concurrency:      2,
		BatchSize:        2,
		PollTimeoutMs:    -1,
		DisableHeartbeat: true,
	})
	worker.On("completed", func(...any) {
		if completed.Add(1) == totalJobs {
			doneOnce.Do(func() { close(allDone) })
		}
	})

	started := time.Now()
	runDone := runInBackground(worker)
	select {
	case <-allDone:
	case <-time.After(3 * time.Second):
		worker.Close()
		awaitClosed(t, runDone, 2*time.Second, "worker close on timeout")
		t.Fatalf("only %d/%d jobs completed before timeout", completed.Load(), totalJobs)
	}
	elapsed := time.Since(started)
	worker.Close()
	awaitClosed(t, runDone, 2*time.Second, "worker close")

	// On the old unconditional 20ms sleep when free <= 0, 20 waves * 20ms >= 380ms.
	if elapsed >= 250*time.Millisecond {
		t.Fatalf("40 fast jobs at Concurrency=2 took %v, want < 250ms (waking immediately on activeChanged)", elapsed)
	}
}

type fastPathInlineInner struct {
	Tag string `msgpack:"tag"`
}

type fastPathStruct struct {
	Count int64               `msgpack:"count"`
	Empty string              `msgpack:"empty,omitempty"`
	Skip  string              `msgpack:"-"`
	At    time.Time           `msgpack:"at"`
	Inner fastPathInlineInner `msgpack:",inline"`
}

type mixedCycleNode struct {
	Back map[string]any `msgpack:"back"`
}

func TestJsSafeFastPathParityAndZeroReflectAllocs(t *testing.T) {
	ts := time.Date(2026, 12, 10, 11, 30, 0, 0, time.UTC)

	// 1. Standard map[string]any, []any, primitives, structs, large int64, unsafe uint64, NaN/+Inf.
	input := map[string]any{
		"nil":       nil,
		"bool":      true,
		"str":       "hello",
		"i32":       int32(-42),
		"intSmall":  123,
		"intBig":    int64(9_999_999_999_999),
		"uintHuge":  uint64((1 << 53) + 777),
		"uintMax":   uint64(math.MaxUint64),
		"f64":       3.14159,
		"f32":       float32(2.5),
		"nan":       math.NaN(),
		"posInf":    math.Inf(1),
		"negInf":    math.Inf(-1),
		"bytes":     []byte{1, 2, 3},
		"nilBytes":  []byte(nil),
		"nilSlice":  []any(nil),
		"emptyList": []any{},
		"list":      []any{"a", int64(5_000_000_000), map[string]any{"k": "v"}},
		"time":      ts,
		"struct": fastPathStruct{
			Count: 8_000_000_000,
			Skip:  "hidden",
			At:    ts,
			Inner: fastPathInlineInner{Tag: "inlined"},
		},
	}

	got, err := jsSafe(input)
	if err != nil {
		t.Fatalf("jsSafe valid composite failed: %v", err)
	}
	out := got.(map[string]any)
	if out["nil"] != nil || out["bool"] != true || out["str"] != "hello" {
		t.Fatalf("primitive mismatch: %#v", out)
	}
	if _, ok := out["intBig"].(float64); !ok {
		t.Fatalf("int64 > MaxInt32 got %T, want float64", out["intBig"])
	}
	if out["uintHuge"] != float64(uint64((1<<53)+777)) || out["uintMax"] != float64(uint64(math.MaxUint64)) {
		t.Fatalf("uint64 > MaxSafeJSInt mismatch: huge=%#v max=%#v", out["uintHuge"], out["uintMax"])
	}
	if !math.IsNaN(out["nan"].(float64)) || !math.IsInf(out["posInf"].(float64), 1) || !math.IsInf(out["negInf"].(float64), -1) {
		t.Fatalf("non-finite floats altered: nan=%v +inf=%v -inf=%v", out["nan"], out["posInf"], out["negInf"])
	}
	if out["nilBytes"] != nil || out["nilSlice"] != nil {
		t.Fatalf("typed nil slice must normalize to nil: bytes=%#v slice=%#v", out["nilBytes"], out["nilSlice"])
	}
	if emptyList, ok := out["emptyList"].([]any); !ok || emptyList == nil || len(emptyList) != 0 {
		t.Fatalf("empty []any must stay non-nil empty []any, got %#v", out["emptyList"])
	}
	if out["time"] != float64(ts.UnixMilli()) {
		t.Fatalf("time.Time = %#v, want %v", out["time"], float64(ts.UnixMilli()))
	}
	st := out["struct"].(map[string]any)
	if st["count"] != float64(8_000_000_000) || st["tag"] != "inlined" || st["at"] != float64(ts.UnixMilli()) {
		t.Fatalf("struct encoding mismatch: %#v", st)
	}
	if _, hasEmpty := st["empty"]; hasEmpty {
		t.Fatalf("omitempty field was not omitted: %#v", st)
	}
	if _, hasSkip := st["Skip"]; hasSkip {
		t.Fatalf("msgpack:\"-\" field was not skipped: %#v", st)
	}

	// 2. Non-string map keys and cyclic graphs (map, slice, pointer, and mixed fast->reflect->fast) MUST fail.
	cycMap := map[string]any{}
	cycMap["self"] = cycMap
	if _, err := jsSafe(cycMap); err == nil {
		t.Fatal("cyclic map[string]any must return an error")
	}

	cycSlice := make([]any, 1)
	cycSlice[0] = cycSlice
	if _, err := jsSafe(cycSlice); err == nil {
		t.Fatal("cyclic []any must return an error")
	}

	cycPtr := &cyclicPayload{}
	cycPtr.Next = cycPtr
	if _, err := jsSafe(cycPtr); err == nil {
		t.Fatal("cyclic struct pointer must return an error")
	}

	mixedMap := map[string]any{}
	mixedMap["node"] = &mixedCycleNode{Back: mixedMap}
	if _, err := jsSafe(mixedMap); err == nil {
		t.Fatal("mixed map[string]any -> *struct -> map[string]any cycle must return an error")
	}

	if _, err := jsSafe(map[string]any{"bad": map[int]string{1: "x"}}); err == nil {
		t.Fatal("non-string map key must return an error")
	}

	// Non-cyclic diamond sharing of the same map[string]any / []any across two sibling keys MUST pass!
	sharedLeafMap := map[string]any{"k": "shared"}
	sharedLeafSlice := []any{"s1", "s2"}
	diamond := map[string]any{
		"a": sharedLeafMap,
		"b": sharedLeafMap,
		"c": sharedLeafSlice,
		"d": sharedLeafSlice,
	}
	if _, err := jsSafe(diamond); err != nil {
		t.Fatalf("non-cyclic diamond sharing falsely rejected as cyclic: %v", err)
	}

	// 3. Hot-path zero-allocation assertions on already-normalized wire maps, optionsToWire(nil), and empty Worker.emit.
	wireCmd := map[string]any{
		"cmd":    "ACKB",
		"reqId":  "go-42",
		"ids":    []any{"j-1", "j-2"},
		"tokens": []any{"t-1", "t-2"},
		"meta":   map[string]any{"ok": true, "n": int64(7), "f": 1.5, "raw": []byte{9}},
	}
	jsAllocs := testing.AllocsPerRun(200, func() {
		res, err := jsSafe(wireCmd)
		if err != nil || res == nil {
			t.Fatal(err)
		}
	})
	if jsAllocs != 0 {
		t.Fatalf("jsSafe on normalized wire map[string]any/[]any allocated %.1f objects/op, want 0", jsAllocs)
	}

	optAllocs := testing.AllocsPerRun(200, func() {
		w, err := optionsToWire(nil)
		if err != nil || len(w) != 0 {
			t.Fatal(err)
		}
	})
	if optAllocs != 0 {
		t.Fatalf("optionsToWire(nil) allocated %.1f objects/op, want 0", optAllocs)
	}

	idleWorker := NewWorker("emit-alloc", func(*Job) (any, error) { return nil, nil }, WorkerOptions{DisableHeartbeat: true})
	defer idleWorker.Close()
	emitAllocs := testing.AllocsPerRun(200, func() {
		idleWorker.emit("completed")
	})
	if emitAllocs != 0 {
		t.Fatalf("Worker.emit with no listeners allocated %.1f objects/op, want 0", emitAllocs)
	}
}

func TestWorkerAckBatchDynamicFrontierAndOutcomeParity(t *testing.T) {
	t.Run("coalesces concurrent completions into ACKB with dynamic frontier and uses ACK for solo completion", func(t *testing.T) {
		queue := testQueue(t, "ackb-frontier")
		wave1IDs, err := queue.AddBulk([]BulkEntry{
			{Name: "b-1", Data: "v1"},
			{Name: "b-2", Data: nil},
			{Name: "b-3", Data: "v3"},
		})
		if err != nil {
			t.Fatal(err)
		}
		b1ID, b2ID, b3ID := wave1IDs[0], wave1IDs[1], wave1IDs[2]

		var ackBatchCalls, ackSingleCalls atomic.Int64
		var mu sync.Mutex
		gotResults := map[string]any{}
		gotTokens := map[string]string{}
		procTokens := map[string]string{}

		proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
			switch cmd {
			case "ACKB":
				ackBatchCalls.Add(1)
				ids := asSlice(req["ids"])
				results := asSlice(req["results"])
				tokens := asSlice(req["tokens"])
				mu.Lock()
				for i := range ids {
					id := asString(ids[i])
					gotResults[id] = results[i]
					if i < len(tokens) {
						gotTokens[id] = asString(tokens[i])
					}
				}
				mu.Unlock()
			case "ACK":
				ackSingleCalls.Add(1)
				mu.Lock()
				id := asString(req["id"])
				gotResults[id] = req["result"]
				gotTokens[id] = asString(req["token"])
				mu.Unlock()
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var wave1Arrived atomic.Int64
		wave1Gate := make(chan struct{})
		var completedMu sync.Mutex
		completedResults := map[string]any{}

		// Concurrency=3 < BatchSize=10 exercises dynamic frontier (min(maxBatch, active) == 3).
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			mu.Lock()
			procTokens[job.ID()] = job.Token
			mu.Unlock()
			if job.Name() != "solo-4" {
				if wave1Arrived.Add(1) == 3 {
					close(wave1Gate)
				}
				<-wave1Gate
			}
			if job.ID() == b2ID {
				return nil, nil
			}
			return "res-" + job.Name(), nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			Concurrency:      3,
			BatchSize:        10,
			PollTimeoutMs:    30,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(args ...any) {
			job := args[0].(*Job)
			completedMu.Lock()
			completedResults[job.ID()] = args[1]
			completedMu.Unlock()
		})

		done := runInBackground(worker)
		if !waitUntil(t, 3*time.Second, func() bool {
			completedMu.Lock()
			defer completedMu.Unlock()
			return len(completedResults) == 3
		}) {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			t.Fatalf("expected 3 wave-1 completed jobs, got %d", len(completedResults))
		}

		soloJob, err := queue.Add("solo-4", "v4", nil)
		if err != nil {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			t.Fatal(err)
		}

		if !waitUntil(t, 3*time.Second, func() bool {
			completedMu.Lock()
			defer completedMu.Unlock()
			return len(completedResults) == 4
		}) {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			t.Fatalf("expected 4 completed jobs, got %d", len(completedResults))
		}
		worker.Close()
		awaitClosed(t, done, 2*time.Second, "worker close")

		if ackBatchCalls.Load() != 1 {
			t.Fatalf("ACKB calls = %d, want 1 for 3 concurrent wave-1 completions", ackBatchCalls.Load())
		}
		if ackSingleCalls.Load() != 1 {
			t.Fatalf("single ACK calls = %d, want 1 for solo wave-2 completion", ackSingleCalls.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if val, exists := gotResults[b2ID]; !exists || val != nil {
			t.Fatalf("ACKB did not preserve explicit nil result for %s: exists=%v val=%#v", b2ID, exists, val)
		}
		if gotResults[b1ID] != "res-b-1" || gotResults[b3ID] != "res-b-3" || gotResults[soloJob.ID()] != "res-solo-4" {
			t.Fatalf("unexpected wire results: %#v", gotResults)
		}
		for _, id := range []string{b1ID, b2ID, b3ID, soloJob.ID()} {
			if gotTokens[id] == "" || gotTokens[id] != procTokens[id] {
				t.Fatalf("wire token mismatch for %s: got=%q want=%q", id, gotTokens[id], procTokens[id])
			}
		}
	})

	t.Run("ACKB retries transient errors, suppresses ignoredIds, and isolates item-permanent token errors", func(t *testing.T) {
		oldRetry := terminalRetryBackoff
		terminalRetryBackoff = []time.Duration{2 * time.Millisecond, 2 * time.Millisecond}
		defer func() { terminalRetryBackoff = oldRetry }()

		queue := testQueue(t, "ackb-outcomes")
		w1IDs, err := queue.AddBulk([]BulkEntry{
			{Name: "retired-1", Data: nil},
			{Name: "applied-2", Data: nil},
		})
		if err != nil {
			t.Fatal(err)
		}
		retiredID, appliedID := w1IDs[0], w1IDs[1]

		var idMu sync.Mutex
		var goodID, staleID string
		var ackbWave1Attempts, ackbWave2Attempts atomic.Int64

		proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
			switch cmd {
			case "ACKB":
				ids := asSlice(req["ids"])
				first := asString(ids[0])
				if first == retiredID || first == appliedID {
					if ackbWave1Attempts.Add(1) == 1 {
						return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "PostgreSQL operation queue is saturated"}}
					}
					retiredIdx := 0
					if len(ids) > 1 && asString(ids[1]) == retiredID {
						retiredIdx = 1
					}
					return proxyAction{
						kind: proxyReply,
						reply: map[string]any{
							"ok": true,
							"data": map[string]any{
								"ignoredIndices": []any{retiredIdx},
								"ignoredIds":     []any{retiredID},
							},
						},
					}
				}
				ackbWave2Attempts.Add(1)
				idMu.Lock()
				sid := staleID
				idMu.Unlock()
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid or expired lock token for job " + sid}}
			case "ACK":
				idMu.Lock()
				sid := staleID
				idMu.Unlock()
				if sid != "" && asString(req["id"]) == sid {
					return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid or expired lock token for job " + sid}}
				}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var mu sync.Mutex
		completedIDs := map[string]bool{}
		var errEvents []error
		var w1Bar, w2Bar atomic.Int64
		w1Ch, w2Ch := make(chan struct{}), make(chan struct{})

		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			switch job.Name() {
			case "retired-1", "applied-2":
				if w1Bar.Add(1) == 2 {
					close(w1Ch)
				}
				<-w1Ch
			case "good-sibling", "stale-token":
				if w2Bar.Add(1) == 2 {
					close(w2Ch)
				}
				<-w2Ch
			}
			return "ok-" + job.Name(), nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			Concurrency:      2,
			BatchSize:        2,
			PollTimeoutMs:    30,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(args ...any) {
			mu.Lock()
			completedIDs[args[0].(*Job).ID()] = true
			mu.Unlock()
		})
		worker.On("error", func(args ...any) {
			if err, ok := args[0].(error); ok {
				mu.Lock()
				errEvents = append(errEvents, err)
				mu.Unlock()
			}
		})

		done := runInBackground(worker)
		if !waitUntil(t, 3*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return completedIDs[appliedID]
		}) {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			t.Fatalf("wave 1 applied-2 never completed (w1Attempts=%d)", ackbWave1Attempts.Load())
		}

		w2IDs, err := queue.AddBulk([]BulkEntry{
			{Name: "good-sibling", Data: nil},
			{Name: "stale-token", Data: nil},
		})
		if err != nil {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			t.Fatal(err)
		}
		idMu.Lock()
		goodID, staleID = w2IDs[0], w2IDs[1]
		idMu.Unlock()

		if !waitUntil(t, 3*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return completedIDs[appliedID] && completedIDs[goodID] && len(errEvents) == 1
		}) {
			worker.Close()
			awaitClosed(t, done, 2*time.Second, "worker close")
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("unexpected outcomes: completed=%v errs=%v w1Attempts=%d w2Attempts=%d",
				completedIDs, errEvents, ackbWave1Attempts.Load(), ackbWave2Attempts.Load())
		}
		worker.Close()
		awaitClosed(t, done, 2*time.Second, "worker close")

		mu.Lock()
		defer mu.Unlock()
		if completedIDs[retiredID] {
			t.Fatal("retired-1 in ignoredIds must NOT emit completed")
		}
		if completedIDs[staleID] {
			t.Fatal("stale-token must NOT emit completed")
		}
		if ackbWave1Attempts.Load() != 2 {
			t.Fatalf("wave 1 ACKB attempts = %d, want 2 (1 transient + 1 success)", ackbWave1Attempts.Load())
		}
		if ackbWave2Attempts.Load() != 1 {
			t.Fatalf("wave 2 ACKB attempts = %d, want 1 before per-item isolation", ackbWave2Attempts.Load())
		}
		var cmdErr *CommandError
		if len(errEvents) != 1 || !errors.As(errEvents[0], &cmdErr) {
			t.Fatalf("expected exactly 1 *CommandError from stale-token, got %v", errEvents)
		}
	})

	t.Run("real broker E2E processes 40 concurrent fast jobs with ACKB and persists results", func(t *testing.T) {
		if shared == nil {
			t.Skip("real broker disabled")
		}
		queue := testQueue(t, "ackb-real-e2e")
		const count = 40
		entries := make([]BulkEntry, count)
		for i := range count {
			entries[i] = BulkEntry{
				Name: "work",
				Data: map[string]any{"idx": i},
			}
		}
		ids, err := queue.AddBulk(entries)
		if err != nil {
			t.Fatal(err)
		}

		var completed atomic.Int64
		var workerErrs atomic.Int64
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			idx := asInt(asMap(job.Data())["idx"])
			if idx == 0 {
				return nil, nil
			}
			return fmt.Sprintf("done-%d", idx), nil
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      4,
			BatchSize:        10,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		worker.On("error", func(...any) { workerErrs.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 10*time.Second, func() bool { return completed.Load() == count }) {
			t.Fatalf("completed = %d/%d, workerErrs = %d", completed.Load(), count, workerErrs.Load())
		}
		if workerErrs.Load() != 0 {
			t.Fatalf("unexpected worker errors: %d", workerErrs.Load())
		}
		res0, err := queue.GetResult(ids[0])
		if err != nil || res0 != nil {
			t.Fatalf("job 0 explicit nil result = (%#v, %v), want (nil, nil)", res0, err)
		}
		resLast, err := queue.GetResult(ids[count-1])
		if err != nil || asString(resLast) != fmt.Sprintf("done-%d", count-1) {
			t.Fatalf("last job result = (%#v, %v), want done-%d", resLast, err, count-1)
		}
	})
}

type readCountingConn struct {
	net.Conn
	reads atomic.Int64
}

func (c *readCountingConn) Read(p []byte) (int, error) {
	c.reads.Add(1)
	return c.Conn.Read(p)
}

func TestConnectionBufferedReaderSingleSyscallAndResetOnClose(t *testing.T) {
	queue := testQueue(t, "buf-reader")
	if _, err := queue.Add("j1", nil, nil); err != nil {
		t.Fatal(err)
	}
	eventBody, err := encodeFrame(map[string]any{"type": "event", "event": map[string]any{"ok": true}})
	if err != nil {
		t.Fatal(err)
	}
	var injected atomic.Bool
	proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		if injected.CompareAndSwap(false, true) {
			replyBody, err := encodeFrame(resp)
			if err != nil {
				return proxyAction{kind: proxyForward}
			}
			var stream bytes.Buffer
			stream.Write(encodeRawFrame(t, eventBody))
			stream.Write(encodeRawFrame(t, replyBody))
			// Append trailing partial garbage after reply1, then simulate socket close/reconnect:
			// closeLocked() must reset the buffered reader so stale bytes never leak to socket2.
			stream.Write([]byte{0xde, 0xad, 0xbe, 0xef})
			return proxyAction{kind: proxyRawBytes, rawBytes: stream.Bytes()}
		}
		return proxyAction{kind: proxyForward}
	})

	raw1, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", proxy.port), 5*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	sock1 := &readCountingConn{Conn: raw1}
	conn := NewConnection(Options{Host: "127.0.0.1", Port: proxy.port})
	conn.conn = sock1
	conn.activeConn = sock1
	conn.hasConnected = true
	conn.connected.Store(true)
	conn.generation.Store(0)
	defer conn.Close()

	resp1, err := conn.Call(map[string]any{"cmd": "Count", "queue": queue.Name})
	if err != nil || asInt(resp1["count"]) != 1 {
		t.Fatalf("first Call = (%#v, %v), want count=1", resp1, err)
	}
	if gotReads := sock1.reads.Load(); gotReads != 1 {
		t.Fatalf("back-to-back small frames performed %d socket.Read calls, want 1 via persistent bufio.Reader", gotReads)
	}

	// Tear down socket 1 and let Connection reconnect cleanly on a fresh real TCP socket:
	// stale 0xdeadbeef bytes from sock1 must NOT leak!
	conn.Close()
	if _, err := queue.Add("j2", nil, nil); err != nil {
		t.Fatal(err)
	}
	resp2, err := conn.Call(map[string]any{"cmd": "Count", "queue": queue.Name})
	if err != nil || asInt(resp2["count"]) != 2 {
		t.Fatalf("post-reconnect Call = (%#v, %v), want count=2 (stale reader bytes leaked?)", resp2, err)
	}
}

func TestWorkerAckBatchOversizedFrameFallbackToSingleAck(t *testing.T) {
	t.Run("two valid 33MiB results exceeding 64MiB ACKB fall back to individual ACKs", func(t *testing.T) {
		queue := testQueue(t, "ackb-oversized")
		if _, err := queue.AddBulk([]BulkEntry{{Name: "big-1"}, {Name: "big-2"}}); err != nil {
			t.Fatal(err)
		}
		var ackbCalls, ackCalls atomic.Int64
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			switch cmd {
			case "ACKB":
				ackbCalls.Add(1)
			case "ACK":
				ackCalls.Add(1)
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var arrived atomic.Int64
		gate := make(chan struct{})
		payload := bytes.Repeat([]byte{'a'}, 33*1024*1024)
		var completed, errCount atomic.Int64
		worker := NewWorker(queue.Name, func(*Job) (any, error) {
			if arrived.Add(1) == 2 {
				close(gate)
			}
			<-gate
			return payload, nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			Concurrency:      2,
			BatchSize:        2,
			PollTimeoutMs:    30,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		worker.On("error", func(...any) { errCount.Add(1) })

		done := runInBackground(worker)
		ok := waitUntil(t, 15*time.Second, func() bool {
			return completed.Load() == 2 || errCount.Load() > 0
		})
		worker.Close()
		awaitClosed(t, done, 5*time.Second, "worker close")

		if !ok || completed.Load() != 2 || errCount.Load() != 0 {
			t.Fatalf("completed=%d errors=%d ackCalls=%d ackbCalls=%d, want completed=2 errors=0 ackCalls=2 ackbCalls=0",
				completed.Load(), errCount.Load(), ackCalls.Load(), ackbCalls.Load())
		}
		if ackbCalls.Load() != 0 || ackCalls.Load() != 2 {
			t.Fatalf("wire ackCalls=%d ackbCalls=%d, want ack=2 ackb=0", ackCalls.Load(), ackbCalls.Load())
		}
	})

	t.Run("mixed healthy and >64MiB oversized result isolates only the oversized job", func(t *testing.T) {
		queue := testQueue(t, "ackb-oversized-mixed")
		ids, err := queue.AddBulk([]BulkEntry{{Name: "small-ok"}, {Name: "huge-bad"}})
		if err != nil {
			t.Fatal(err)
		}
		smallID, hugeID := ids[0], ids[1]

		var ackCalls atomic.Int64
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "ACK" {
				ackCalls.Add(1)
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var arrived atomic.Int64
		gate := make(chan struct{})
		huge := bytes.Repeat([]byte{'z'}, MaxFrameSize+1024)
		var mu sync.Mutex
		completedIDs := map[string]bool{}
		var errEvents []error
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			if arrived.Add(1) == 2 {
				close(gate)
			}
			<-gate
			if job.ID() == hugeID {
				return huge, nil
			}
			return "healthy", nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			Concurrency:      2,
			BatchSize:        2,
			PollTimeoutMs:    30,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(args ...any) {
			mu.Lock()
			completedIDs[args[0].(*Job).ID()] = true
			mu.Unlock()
		})
		worker.On("error", func(args ...any) {
			if err, ok := args[0].(error); ok {
				mu.Lock()
				errEvents = append(errEvents, err)
				mu.Unlock()
			}
		})

		done := runInBackground(worker)
		waitUntil(t, 5*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(completedIDs)+len(errEvents) >= 2
		})
		worker.Close()
		awaitClosed(t, done, 3*time.Second, "worker close")

		mu.Lock()
		defer mu.Unlock()
		if !completedIDs[smallID] || completedIDs[hugeID] {
			t.Fatalf("unexpected completedIDs=%v errs=%v", completedIDs, errEvents)
		}
		var cmdErr *CommandError
		if len(errEvents) != 1 || !errors.As(errEvents[0], &cmdErr) {
			t.Fatalf("expected 1 *CommandError for huge-bad, got %v", errEvents)
		}
		if ackCalls.Load() != 1 {
			t.Fatalf("ackCalls=%d, want 1 for small-ok", ackCalls.Load())
		}
	})
}

func TestWorkerWaitSlotOrStopDoesNotStealActiveChangedFromHeartbeatWatcher(t *testing.T) {
	worker := NewWorker("active-chan-isolation", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Concurrency:      1,
		DisableHeartbeat: true,
	})
	defer worker.Close()

	// Saturate concurrency so waitSlotOrStop blocks waiting for a slot to open.
	worker.mu.Lock()
	worker.active[1] = activeDelivery{jobID: "j1", token: "tok1"}
	worker.mu.Unlock()

	waitDone := make(chan struct{})
	go func() {
		worker.waitSlotOrStop(time.Second)
		close(waitDone)
	}()
	time.Sleep(15 * time.Millisecond)

	// Finishing the job must signal BOTH waitSlotOrStop AND activeChanged independently.
	worker.finishJob(1, "j1", "tok1")
	select {
	case <-waitDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waitSlotOrStop did not wake when active delivery finished")
	}
	select {
	case <-worker.activeChanged:
	default:
		t.Fatal("waitSlotOrStop stole the activeChanged token meant for watchIdleHeartbeatInterrupt")
	}
}
