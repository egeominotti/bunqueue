package bunqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

type fakeBroker struct {
	listener net.Listener
	port     int
	mu       sync.Mutex
	conns    []net.Conn
	stopCh   chan struct{}
	nextID   atomic.Int64
	handler  func(connID int64, cmd map[string]any, conn net.Conn) (map[string]any, bool)
	wg       sync.WaitGroup
}

func startFakeBroker(
	t *testing.T,
	handler func(connID int64, cmd map[string]any, conn net.Conn) (map[string]any, bool),
) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fb := &fakeBroker{
		listener: ln,
		port:     ln.Addr().(*net.TCPAddr).Port,
		stopCh:   make(chan struct{}),
		handler:  handler,
	}
	fb.wg.Add(1)
	go fb.acceptLoop()
	t.Cleanup(fb.close)
	return fb
}

func (fb *fakeBroker) acceptLoop() {
	defer fb.wg.Done()
	for {
		conn, err := fb.listener.Accept()
		if err != nil {
			return
		}
		id := fb.nextID.Add(1)
		fb.mu.Lock()
		fb.conns = append(fb.conns, conn)
		fb.mu.Unlock()
		fb.wg.Add(1)
		go fb.serveConn(id, conn)
	}
}

func (fb *fakeBroker) serveConn(connID int64, conn net.Conn) {
	defer fb.wg.Done()
	defer conn.Close()
	for {
		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[:])
		body := make([]byte, length)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		var cmd map[string]any
		if err := msgpack.Unmarshal(body, &cmd); err != nil {
			return
		}
		reply, closeAfter := fb.handler(connID, cmd, conn)
		if reply != nil {
			if _, ok := reply["reqId"]; !ok {
				if reqID, hasReq := cmd["reqId"]; hasReq {
					reply["reqId"] = reqID
				}
			}
			encoded, err := encodeFrame(reply)
			if err != nil {
				return
			}
			frame := make([]byte, 4+len(encoded))
			binary.BigEndian.PutUint32(frame[:4], uint32(len(encoded)))
			copy(frame[4:], encoded)
			if _, err := conn.Write(frame); err != nil {
				return
			}
		}
		if closeAfter {
			return
		}
	}
}

func (fb *fakeBroker) close() {
	select {
	case <-fb.stopCh:
	default:
		close(fb.stopCh)
	}
	_ = fb.listener.Close()
	fb.mu.Lock()
	for _, c := range fb.conns {
		_ = c.Close()
	}
	fb.mu.Unlock()
	fb.wg.Wait()
}

func awaitClosed(t *testing.T, ch <-chan struct{}, timeout time.Duration, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for %s", timeout, label)
	}
}

func TestAuditRegressionWorkerRegisterHeartbeatUnregisterFencingAndJobHeartbeat(t *testing.T) {
	var mu sync.Mutex
	var registerConn, heartbeatConn, unregisterConn int64
	var jobHeartbeats atomic.Int64
	var failHeartbeatOnce atomic.Bool
	failHeartbeatOnce.Store(true)

	delivered := atomic.Bool{}
	releaseJob := make(chan struct{})
	jobStarted := make(chan struct{})

	broker := startFakeBroker(t, func(connID int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "RegisterWorker":
			mu.Lock()
			registerConn = connID
			mu.Unlock()
			return map[string]any{"ok": true, "data": map[string]any{"workerId": cmd["workerId"]}}, false
		case "Heartbeat":
			mu.Lock()
			heartbeatConn = connID
			reg := registerConn
			mu.Unlock()
			if reg != connID {
				return map[string]any{"ok": false, "error": "Worker not found"}, false
			}
			if failHeartbeatOnce.Swap(false) {
				// Simulate a single worker-level Heartbeat failure: JobHeartbeatB must still run!
				return map[string]any{"ok": false, "error": "temporary worker heartbeat error"}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		case "JobHeartbeatB":
			if len(asSlice(cmd["ids"])) > 0 {
				jobHeartbeats.Add(1)
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true, "count": 1}}, false
		case "UnregisterWorker":
			mu.Lock()
			unregisterConn = connID
			reg := registerConn
			mu.Unlock()
			if reg != connID {
				return map[string]any{"ok": false, "error": "Worker not found"}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"removed": true}}, false
		case "PULLB":
			if delivered.CompareAndSwap(false, true) {
				return map[string]any{
					"ok":     true,
					"jobs":   []any{map[string]any{"id": "j-1", "name": "work", "data": nil}},
					"tokens": []any{"tok-1"},
				}, false
			}
			time.Sleep(15 * time.Millisecond)
			return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
		case "ACK":
			return map[string]any{"ok": true}, false
		default:
			return map[string]any{"ok": true}, false
		}
	})

	worker := NewWorker("fence-q", func(*Job) (any, error) {
		close(jobStarted)
		<-releaseJob
		return "done", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               broker.port,
		PollTimeoutMs:      50,
		HeartbeatIntervalS: 0.02,
	})

	done := make(chan struct{})
	go func() {
		worker.Run()
		close(done)
	}()

	select {
	case <-jobStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("job did not start")
	}

	if !waitUntil(t, 2*time.Second, func() bool { return jobHeartbeats.Load() >= 2 }) {
		close(releaseJob)
		worker.Stop()
		<-done
		t.Fatalf("JobHeartbeatB starved (got %d); Heartbeat fencing or early return broke lease renewal", jobHeartbeats.Load())
	}

	close(releaseJob)
	worker.Stop()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not stop")
	}

	mu.Lock()
	defer mu.Unlock()
	if registerConn == 0 || registerConn != heartbeatConn || registerConn != unregisterConn {
		t.Fatalf("PostgreSQL fencing violation: RegisterWorker=%d Heartbeat=%d UnregisterWorker=%d (must share one connection)",
			registerConn, heartbeatConn, unregisterConn)
	}
}

func TestAuditRegressionWorkerStopBeforeRunExitsImmediately(t *testing.T) {
	worker := NewWorker("stop-before-run", func(*Job) (any, error) { return "ok", nil },
		WorkerOptions{Host: "127.0.0.1", Port: 1, DisableHeartbeat: true})
	worker.Stop()

	done := make(chan struct{})
	go func() {
		worker.Run()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		worker.Stop()
		t.Fatal("Run() hung after Stop() was called before Run()")
	}
}

func TestAuditRegressionWorkerStopInterruptsLongPollPromptly(t *testing.T) {
	pullStarted := make(chan struct{}, 1)
	stopBroker := make(chan struct{})
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "PULLB":
			select {
			case pullStarted <- struct{}{}:
			default:
			}
			// Simulate a 5s server-side long poll (unblocked on broker close).
			select {
			case <-stopBroker:
				return nil, true
			case <-time.After(5 * time.Second):
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			}
		default:
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		}
	})
	t.Cleanup(func() { close(stopBroker) })

	worker := NewWorker("long-poll-stop", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             broker.port,
		PollTimeoutMs:    5000,
		DisableHeartbeat: true,
	})
	done := make(chan struct{})
	go func() {
		worker.Run()
		close(done)
	}()
	select {
	case <-pullStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("PULLB never reached broker")
	}
	started := time.Now()
	worker.Stop()
	select {
	case <-done:
		if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
			t.Fatalf("Stop() stalled for %v waiting for long-poll PULLB", elapsed)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Stop() hung waiting for long-poll PULLB")
	}
}

func TestAuditRegressionWorkerConcurrentCloseSingleClosedEventAndDrain(t *testing.T) {
	jobStarted := make(chan struct{})
	releaseJob := make(chan struct{})
	var heartbeatsDuringDrain atomic.Int64
	delivered := atomic.Bool{}

	stopBroker := make(chan struct{})
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "PULLB":
			if delivered.CompareAndSwap(false, true) {
				return map[string]any{
					"ok":     true,
					"jobs":   []any{map[string]any{"id": "drain-1", "name": "work", "data": nil}},
					"tokens": []any{"tok-drain"},
				}, false
			}
			select {
			case <-stopBroker:
				return nil, true
			case <-time.After(3 * time.Second):
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			}
		case "JobHeartbeatB":
			heartbeatsDuringDrain.Add(1)
			return map[string]any{"ok": true, "data": map[string]any{"ok": true, "count": 1}}, false
		default:
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		}
	})
	t.Cleanup(func() { close(stopBroker) })

	var closedEvents atomic.Int64
	var jobFinished atomic.Bool
	worker := NewWorker("drain-close", func(*Job) (any, error) {
		close(jobStarted)
		<-releaseJob
		jobFinished.Store(true)
		return "ok", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               broker.port,
		PollTimeoutMs:      3000,
		HeartbeatIntervalS: 0.02,
	})
	worker.On("closed", func(...any) { closedEvents.Add(1) })

	runDone := make(chan struct{})
	go func() {
		worker.Run()
		close(runDone)
	}()

	select {
	case <-jobStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("job did not start")
	}

	var closeWG sync.WaitGroup
	for range 4 {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			worker.Close()
		}()
	}

	// While Close() is draining the in-flight job, heartbeats must keep firing.
	if !waitUntil(t, 1*time.Second, func() bool { return heartbeatsDuringDrain.Load() >= 2 }) {
		close(releaseJob)
		t.Fatalf("heartbeats stopped during Close() drain: got %d", heartbeatsDuringDrain.Load())
	}
	if closedEvents.Load() != 0 {
		close(releaseJob)
		t.Fatalf("closed fired prematurely before in-flight job settled: %d", closedEvents.Load())
	}

	close(releaseJob)
	closeWG.Wait()
	awaitClosed(t, runDone, 3*time.Second, "worker Run exit after concurrent Close")

	if !jobFinished.Load() {
		t.Fatal("Close() returned before in-flight job completed")
	}
	if closedEvents.Load() != 1 {
		t.Fatalf("closed event emitted %d times, want exactly 1", closedEvents.Load())
	}
}

func TestAuditRegressionWorkerRedeliveredJobKeepsNewerTokenAndSlots(t *testing.T) {
	var pulls atomic.Int64
	var mu sync.Mutex
	var renewedTokens []string
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	firstAcked := make(chan struct{})
	firstCompleted := make(chan struct{})
	var firstCompletedOnce sync.Once
	var releaseFirstOnce sync.Once
	var releaseSecondOnce sync.Once
	unlockAll := func() {
		releaseFirstOnce.Do(func() { close(releaseFirst) })
		releaseSecondOnce.Do(func() { close(releaseSecond) })
	}

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "PULLB":
			n := pulls.Add(1)
			if n == 1 {
				return map[string]any{
					"ok":     true,
					"jobs":   []any{map[string]any{"id": "dup-job", "name": "x", "data": nil}},
					"tokens": []any{"tok-1"},
				}, false
			}
			if n == 2 {
				return map[string]any{
					"ok":     true,
					"jobs":   []any{map[string]any{"id": "dup-job", "name": "x", "data": nil}},
					"tokens": []any{"tok-2"},
				}, false
			}
			time.Sleep(15 * time.Millisecond)
			return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
		case "JobHeartbeatB":
			mu.Lock()
			for _, tok := range asSlice(cmd["tokens"]) {
				renewedTokens = append(renewedTokens, asString(tok))
			}
			mu.Unlock()
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		case "ACK":
			if asString(cmd["token"]) == "tok-1" {
				close(firstAcked)
			}
			return map[string]any{"ok": true}, false
		default:
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		}
	})

	worker := NewWorker("redelivery", func(job *Job) (any, error) {
		if job.Token == "tok-1" {
			close(firstStarted)
			<-releaseFirst
			return "first", nil
		}
		close(secondStarted)
		<-releaseSecond
		return "second", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               broker.port,
		Concurrency:        2,
		BatchSize:          1,
		PollTimeoutMs:      50,
		HeartbeatIntervalS: 0.02,
	})
	worker.On("completed", func(args ...any) {
		if len(args) > 0 {
			if job, ok := args[0].(*Job); ok && job.Token == "tok-1" {
				firstCompletedOnce.Do(func() { close(firstCompleted) })
			}
		}
	})

	done := make(chan struct{})
	go func() {
		worker.Run()
		close(done)
	}()
	defer func() {
		unlockAll()
		worker.Stop()
		awaitClosed(t, done, 3*time.Second, "worker Run exit")
	}()

	awaitClosed(t, firstStarted, 3*time.Second, "first delivery start")
	awaitClosed(t, secondStarted, 3*time.Second, "second delivery start")
	if free := worker.freeSlots(); free != 0 {
		t.Fatalf("with 2 active deliveries on Concurrency=2, freeSlots() = %d, want 0", free)
	}

	releaseFirstOnce.Do(func() { close(releaseFirst) })
	awaitClosed(t, firstAcked, 3*time.Second, "first delivery ACK")
	awaitClosed(t, firstCompleted, 3*time.Second, "first delivery completion")

	if !waitUntil(t, 2*time.Second, func() bool { return worker.freeSlots() == 1 }) {
		t.Fatalf("after first delivery finished, freeSlots() = %d, want 1 (second delivery still running)", worker.freeSlots())
	}

	mu.Lock()
	renewedTokens = nil
	mu.Unlock()
	if !waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, tok := range renewedTokens {
			if tok == "tok-2" {
				return true
			}
		}
		return false
	}) {
		t.Fatal("older delivery finishJob deleted newer delivery tok-2 from active heartbeats")
	}
	if free := worker.freeSlots(); free != 1 {
		t.Fatalf("while second delivery is still active, freeSlots() = %d, want 1", free)
	}
}

func TestAuditRegressionWorkerGroupPullOptionsWireOmitEmpty(t *testing.T) {
	cases := []struct {
		name      string
		group     *GroupPullOptions
		wantGroup map[string]any
	}{
		{name: "nil group omits field", group: nil, wantGroup: nil},
		{name: "empty GroupPullOptions omits field", group: &GroupPullOptions{}, wantGroup: nil},
		{
			name:      "concurrency only",
			group:     &GroupPullOptions{Concurrency: 2},
			wantGroup: map[string]any{"concurrency": 2},
		},
		{
			name: "concurrency and limit",
			group: &GroupPullOptions{
				Concurrency: 3,
				Limit:       &GroupRateLimit{Max: 10, Duration: 2000},
			},
			wantGroup: map[string]any{
				"concurrency": 3,
				"limit":       map[string]any{"max": 10, "duration": 2000},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var pullCmd map[string]any
			pulled := make(chan struct{})
			var pulledOnce sync.Once

			broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
				if asString(cmd["cmd"]) == "PULLB" {
					mu.Lock()
					if pullCmd == nil {
						pullCmd = cmd
					}
					mu.Unlock()
					pulledOnce.Do(func() { close(pulled) })
					return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
				}
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			})

			worker := NewWorker("grp-wire", func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             broker.port,
				PollTimeoutMs:    50,
				DisableHeartbeat: true,
				Group:            tc.group,
			})
			done := make(chan struct{})
			go func() {
				worker.Run()
				close(done)
			}()
			awaitClosed(t, pulled, 3*time.Second, "first PULLB")
			worker.Stop()
			awaitClosed(t, done, 3*time.Second, "worker stop")

			mu.Lock()
			gotGroup, present := pullCmd["group"]
			mu.Unlock()
			if tc.wantGroup == nil {
				if present {
					t.Fatalf("PULLB must omit group for %s, got %#v", tc.name, gotGroup)
				}
				return
			}
			if !present {
				t.Fatalf("PULLB missing expected group field for %s", tc.name)
			}
			gotMap := asMap(gotGroup)
			if asInt(gotMap["concurrency"]) != asInt(tc.wantGroup["concurrency"]) {
				t.Fatalf("group.concurrency = %v, want %v", gotMap["concurrency"], tc.wantGroup["concurrency"])
			}
			if wantLimit, hasLimit := tc.wantGroup["limit"]; hasLimit {
				gotLimit := asMap(gotMap["limit"])
				wantLimitMap := asMap(wantLimit)
				if asInt(gotLimit["max"]) != asInt(wantLimitMap["max"]) ||
					asInt(gotLimit["duration"]) != asInt(wantLimitMap["duration"]) {
					t.Fatalf("group.limit = %#v, want %#v", gotLimit, wantLimitMap)
				}
			} else if _, hasGotLimit := gotMap["limit"]; hasGotLimit {
				t.Fatalf("unexpected group.limit = %#v", gotMap["limit"])
			}
		})
	}
}

func TestAuditRegressionWorkerAckFailRetryTransientAndFailFastPermanent(t *testing.T) {
	t.Run("transient ACK retries and succeeds", func(t *testing.T) {
		var delivered atomic.Bool
		var ackAttempts atomic.Int64
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "PULLB":
				if delivered.CompareAndSwap(false, true) {
					return map[string]any{
						"ok":     true,
						"jobs":   []any{map[string]any{"id": "ack-retry", "name": "t", "data": nil}},
						"tokens": []any{"tok-a"},
					}, false
				}
				time.Sleep(20 * time.Millisecond)
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			case "ACK":
				n := ackAttempts.Add(1)
				if n == 1 {
					return nil, true // abrupt TCP drop
				}
				if n == 2 {
					return map[string]any{"ok": false, "error": "PostgreSQL operation queue is saturated"}, false
				}
				return map[string]any{"ok": true}, false
			default:
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			}
		})

		var completed, workerErrors atomic.Int64
		worker := NewWorker("ack-retry-q", func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
			Host: "127.0.0.1", Port: broker.port, PollTimeoutMs: 50, DisableHeartbeat: true,
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		worker.On("error", func(...any) { workerErrors.Add(1) })
		done := make(chan struct{})
		go func() { worker.Run(); close(done) }()

		if !waitUntil(t, 5*time.Second, func() bool { return completed.Load() == 1 }) {
			worker.Stop()
			<-done
			t.Fatalf("transient ACK never succeeded (attempts=%d errors=%d)", ackAttempts.Load(), workerErrors.Load())
		}
		worker.Stop()
		<-done
		if ackAttempts.Load() != 3 || workerErrors.Load() != 0 {
			t.Fatalf("attempts=%d errors=%d, want 3 / 0", ackAttempts.Load(), workerErrors.Load())
		}
	})

	t.Run("permanent FAIL fails fast without retry", func(t *testing.T) {
		var delivered atomic.Bool
		var failAttempts atomic.Int64
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "PULLB":
				if delivered.CompareAndSwap(false, true) {
					return map[string]any{
						"ok":     true,
						"jobs":   []any{map[string]any{"id": "fail-perm", "name": "t", "data": nil}},
						"tokens": []any{"tok-b"},
					}, false
				}
				time.Sleep(20 * time.Millisecond)
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			case "FAIL":
				failAttempts.Add(1)
				return map[string]any{"ok": false, "error": "Invalid lock token"}, false
			default:
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			}
		})

		var workerErrors atomic.Int64
		worker := NewWorker("fail-perm-q", func(*Job) (any, error) { return nil, errors.New("boom") }, WorkerOptions{
			Host: "127.0.0.1", Port: broker.port, PollTimeoutMs: 50, DisableHeartbeat: true,
		})
		worker.On("error", func(...any) { workerErrors.Add(1) })
		done := make(chan struct{})
		go func() { worker.Run(); close(done) }()

		if !waitUntil(t, 3*time.Second, func() bool { return workerErrors.Load() >= 1 }) {
			worker.Stop()
			<-done
			t.Fatal("permanent FAIL error never emitted")
		}
		worker.Stop()
		<-done
		if failAttempts.Load() != 1 {
			t.Fatalf("permanent FAIL retried: attempts=%d, want 1", failAttempts.Load())
		}
	})
}

func TestAuditRegressionWorkerWrappedUnrecoverablePanicAndNilAckResult(t *testing.T) {
	var mu sync.Mutex
	var ackCmd, failCmd map[string]any
	var pulls atomic.Int64

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "PULLB":
			n := pulls.Add(1)
			if n == 1 {
				return map[string]any{
					"ok": true,
					"jobs": []any{
						map[string]any{"id": "nil-res", "name": "nil", "data": nil},
						map[string]any{"id": "wrap-unrec", "name": "panic", "data": nil},
					},
					"tokens": []any{"t1", "t2"},
				}, false
			}
			time.Sleep(20 * time.Millisecond)
			return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
		case "ACK":
			mu.Lock()
			ackCmd = cmd
			mu.Unlock()
			return map[string]any{"ok": true}, false
		case "FAIL":
			mu.Lock()
			failCmd = cmd
			mu.Unlock()
			return map[string]any{"ok": true}, false
		default:
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		}
	})

	worker := NewWorker("ack-nil-wrap", func(job *Job) (any, error) {
		if job.ID() == "nil-res" {
			return nil, nil
		}
		panic(fmt.Errorf("outer context: %w", NewUnrecoverableError("poison")))
	}, WorkerOptions{
		Host: "127.0.0.1", Port: broker.port, Concurrency: 2, PollTimeoutMs: 50, DisableHeartbeat: true,
	})
	done := make(chan struct{})
	go func() { worker.Run(); close(done) }()

	if !waitUntil(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return ackCmd != nil && failCmd != nil
	}) {
		worker.Stop()
		<-done
		t.Fatal("ACK and FAIL were not both observed")
	}
	worker.Stop()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if val, present := ackCmd["result"]; !present || val != nil {
		t.Fatalf("ACK stripped explicit nil result: present=%v val=%#v cmd=%#v", present, val, ackCmd)
	}
	if !asBool(failCmd["unrecoverable"]) {
		t.Fatalf("wrapped *UnrecoverableError panic lost unrecoverable=true: %#v", failCmd)
	}
}
