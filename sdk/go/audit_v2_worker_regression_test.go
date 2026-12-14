package bunqueue

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestAuditRegressionWorkerReregistersAfterBrokerRestartWithoutHeartbeatAndKeepsBatch(t *testing.T) {
	queue := testQueue(t, "restart-no-hb")
	var registers atomic.Int64
	var pulls atomic.Int64
	var restarted atomic.Bool
	var completed atomic.Int64

	var proxyPtr atomic.Pointer[realTCPProxy]
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		switch cmd {
		case "RegisterWorker":
			registers.Add(1)
		case "PULLB":
			n := pulls.Add(1)
			if n == 2 && restarted.CompareAndSwap(false, true) {
				// Push a real job BEFORE dropping all sockets so the very first PULLB
				// on the reconnected socket delivers a real job batch that must NOT be dropped.
				if _, err := queue.Add("work", nil, nil); err != nil {
					t.Errorf("queue.Add before simulated restart: %v", err)
				}
				if p := proxyPtr.Load(); p != nil {
					p.mu.Lock()
					conns := make([]net.Conn, 0, len(p.conns))
					for c := range p.conns {
						conns = append(conns, c)
					}
					p.mu.Unlock()
					for _, c := range conns {
						_ = c.Close()
					}
				}
				return proxyAction{kind: proxyDrop}
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)
	proxyPtr.Store(proxy)

	oldBackoff := workerBackoff
	workerBackoff = []time.Duration{20 * time.Millisecond}
	defer func() { workerBackoff = oldBackoff }()

	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		return "done", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		PollTimeoutMs:    30,
		DisableHeartbeat: true,
	})
	worker.On("completed", func(...any) { completed.Add(1) })
	done := runInBackground(worker)
	defer func() {
		worker.Stop()
		awaitClosed(t, done, 3*time.Second, "worker stop")
	}()

	if !waitUntil(t, 4*time.Second, func() bool {
		return completed.Load() == 1 && registers.Load() >= 2
	}) {
		t.Fatalf("after broker restart with DisableHeartbeat: completed=%d registers=%d, want 1 and >=2",
			completed.Load(), registers.Load())
	}
}

func TestAuditRegressionWorkerHeartbeatWorkerNotFoundReregistersImmediately(t *testing.T) {
	queue := testQueue(t, "hb-not-found")
	var registers atomic.Int64
	var failNotFoundOnce atomic.Bool
	failNotFoundOnce.Store(true)

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		switch cmd {
		case "RegisterWorker":
			registers.Add(1)
		case "Heartbeat":
			if failNotFoundOnce.Swap(false) {
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "WORKER NOT FOUND"}}
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(queue.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		PollTimeoutMs:      30,
		HeartbeatIntervalS: 0.02,
	})
	done := runInBackground(worker)
	defer func() {
		worker.Stop()
		awaitClosed(t, done, 3*time.Second, "worker stop")
	}()

	if !waitUntil(t, 3*time.Second, func() bool { return registers.Load() >= 2 }) {
		t.Fatalf("Heartbeat 'WORKER NOT FOUND' did not trigger immediate re-registration (registers=%d)", registers.Load())
	}
}

func TestAuditRegressionConnectionStateLockFreeDuringBlockingCall(t *testing.T) {
	inCall := make(chan struct{})
	var inCallOnce sync.Once
	release := make(chan struct{})
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "Ping" {
			inCallOnce.Do(func() { close(inCall) })
			<-release
		}
		return proxyAction{kind: proxyForward}
	}, nil)
	t.Cleanup(unlock)

	conn := NewConnection(Options{Host: "127.0.0.1", Port: proxy.port})
	defer conn.Close()
	if err := conn.EnsureConnected(); err != nil {
		t.Fatal(err)
	}

	callDone := make(chan error, 1)
	go func() {
		_, err := conn.CallTimeout(map[string]any{"cmd": "Ping"}, 3*time.Second)
		callDone <- err
	}()
	awaitClosed(t, inCall, 2*time.Second, "Ping command in flight")

	checked := make(chan struct{})
	go func() {
		if !conn.IsConnected() {
			t.Errorf("IsConnected() = false while connected")
		}
		if conn.Generation() != 0 {
			t.Errorf("Generation() = %d, want 0", conn.Generation())
		}
		close(checked)
	}()

	select {
	case <-checked:
	case <-time.After(150 * time.Millisecond):
		unlock()
		t.Fatal("IsConnected()/Generation() blocked on Connection.mu while CallTimeout was in flight")
	}
	unlock()
	if err := <-callDone; err != nil {
		t.Fatal(err)
	}
}

func TestAuditRegressionSendHeartbeatShortCircuitsOnRegisterConnectionError(t *testing.T) {
	var registerCalls, hbCalls, jobHbCalls atomic.Int64
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		switch cmd {
		case "RegisterWorker":
			registerCalls.Add(1)
			return proxyAction{kind: proxyDrop} // abrupt EOF -> *ConnectionError
		case "Heartbeat":
			hbCalls.Add(1)
		case "JobHeartbeatB":
			jobHbCalls.Add(1)
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(uniqueName("hb-short-circuit"), func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		DisableHeartbeat: true,
	})
	defer worker.Close()
	worker.mu.Lock()
	worker.active[1] = activeDelivery{jobID: "j1", token: "tok1"}
	worker.mu.Unlock()

	worker.sendHeartbeat()

	if registerCalls.Load() == 0 {
		t.Fatal("expected RegisterWorker attempt")
	}
	if hbCalls.Load() != 0 || jobHbCalls.Load() != 0 {
		t.Fatalf("sendHeartbeat did not short-circuit after RegisterWorker ConnectionError: Heartbeat=%d JobHeartbeatB=%d",
			hbCalls.Load(), jobHbCalls.Load())
	}
}

func TestAuditRegressionWorkerStopInterruptsStalledHeartbeatConnection(t *testing.T) {
	t.Run("startup safeRegister stalled", func(t *testing.T) {
		regArrived := make(chan struct{}, 1)
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "RegisterWorker" {
				select {
				case regArrived <- struct{}{}:
				default:
				}
				return proxyAction{kind: proxyHold}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		worker := NewWorker(uniqueName("stall-reg"), func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			DisableHeartbeat: true,
		})
		done := runInBackground(worker)
		awaitClosed(t, regArrived, 2*time.Second, "RegisterWorker arrival")

		started := time.Now()
		worker.Stop()
		select {
		case <-done:
			if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
				t.Fatalf("Stop() stalled %v on startup RegisterWorker", elapsed)
			}
		case <-time.After(800 * time.Millisecond):
			t.Fatal("Stop() hung waiting on stalled startup RegisterWorker")
		}
	})

	t.Run("in-flight Heartbeat stalled on Close", func(t *testing.T) {
		queue := testQueue(t, "stall-hb")
		hbArrived := make(chan struct{}, 1)
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "Heartbeat" {
				select {
				case hbArrived <- struct{}{}:
				default:
				}
				return proxyAction{kind: proxyHold}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		worker := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:               "127.0.0.1",
			Port:               proxy.port,
			PollTimeoutMs:      5000,
			HeartbeatIntervalS: 0.02,
		})
		done := runInBackground(worker)
		awaitClosed(t, hbArrived, 2*time.Second, "Heartbeat arrival")

		started := time.Now()
		worker.Close()
		elapsed := time.Since(started)
		if elapsed > 600*time.Millisecond {
			t.Fatalf("Close() stalled %v on hung Heartbeat", elapsed)
		}
		awaitClosed(t, done, 500*time.Millisecond, "Run exit after Close")
	})
}

func TestAuditRegressionWorkerCloseReentrantInsideClosedListenerNoDeadlock(t *testing.T) {
	worker := NewWorker("reentrant-close", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host: "127.0.0.1", Port: 1, DisableHeartbeat: true,
	})
	var closedCalls atomic.Int64
	worker.On("closed", func(...any) {
		closedCalls.Add(1)
		worker.Close() // re-entrant Close inside closed listener must NOT deadlock!
	})

	done := make(chan struct{})
	go func() {
		worker.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("re-entrant Worker.Close() inside 'closed' listener deadlocked on sync.Once")
	}
	if closedCalls.Load() != 1 {
		t.Fatalf("closed listener ran %d times, want 1", closedCalls.Load())
	}
}

func TestAuditRegressionSendHeartbeatChunksJobHeartbeatBAt10000(t *testing.T) {
	var mu sync.Mutex
	var batchSizes []int
	seenIDs := map[string]string{}

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		if cmd == "JobHeartbeatB" {
			ids := asSlice(req["ids"])
			tokens := asSlice(req["tokens"])
			mu.Lock()
			batchSizes = append(batchSizes, len(ids))
			for i := range ids {
				seenIDs[asString(ids[i])] = asString(tokens[i])
			}
			mu.Unlock()
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(uniqueName("chunk-hb"), func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		DisableHeartbeat: true,
	})
	defer worker.Close()

	const total = 20_005
	worker.mu.Lock()
	for i := range total {
		worker.active[uint64(i+1)] = activeDelivery{
			jobID: fmt.Sprintf("job-%d", i),
			token: fmt.Sprintf("tok-%d", i),
		}
	}
	worker.mu.Unlock()

	worker.sendHeartbeat()

	mu.Lock()
	defer mu.Unlock()
	if len(batchSizes) != 3 || batchSizes[0] != 10_000 || batchSizes[1] != 10_000 || batchSizes[2] != 5 {
		t.Fatalf("JobHeartbeatB chunk sizes = %v, want [10000 10000 5]", batchSizes)
	}
	if len(seenIDs) != total {
		t.Fatalf("renewed unique job IDs = %d, want %d", len(seenIDs), total)
	}
}

func TestAuditRegressionPullBPreValidatesMalformedBatchBeforeDispatch(t *testing.T) {
	cases := []struct {
		name string
		resp map[string]any
	}{
		{
			name: "mismatched tokens length",
			resp: map[string]any{
				"ok": true,
				"jobs": []any{
					map[string]any{"id": "good-1", "name": "ok"},
					map[string]any{"id": "good-2", "name": "ok"},
				},
				"tokens": []any{"tok-1"},
			},
		},
		{
			name: "empty token in second entry",
			resp: map[string]any{
				"ok": true,
				"jobs": []any{
					map[string]any{"id": "good-1", "name": "ok"},
					map[string]any{"id": "good-2", "name": "ok"},
				},
				"tokens": []any{"tok-1", ""},
			},
		},
		{
			name: "missing id in second job",
			resp: map[string]any{
				"ok": true,
				"jobs": []any{
					map[string]any{"id": "good-1", "name": "ok"},
					map[string]any{"name": "missing-id"},
				},
				"tokens": []any{"tok-1", "tok-2"},
			},
		},
		{
			name: "non-map job entry",
			resp: map[string]any{
				"ok": true,
				"jobs": []any{
					map[string]any{"id": "good-1", "name": "ok"},
					"not-a-job-map",
				},
				"tokens": []any{"tok-1", "tok-2"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var sent atomic.Bool
			proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
				if cmd == "PULLB" && sent.CompareAndSwap(false, true) {
					return proxyAction{kind: proxyReply, reply: tc.resp}
				}
				return proxyAction{kind: proxyForward}
			}, nil)

			var procCalls atomic.Int64
			worker := NewWorker(uniqueName("bad-pullb"), func(*Job) (any, error) {
				procCalls.Add(1)
				return "ok", nil
			}, WorkerOptions{
				Host: "127.0.0.1", Port: proxy.port, PollTimeoutMs: 50, DisableHeartbeat: true,
			})
			defer worker.Close()

			err := worker.pollOnce()
			if err == nil {
				t.Fatalf("malformed PULLB (%s) must return error", tc.name)
			}
			if procCalls.Load() != 0 {
				t.Fatalf("malformed PULLB (%s) dispatched %d jobs before validation", tc.name, procCalls.Load())
			}
		})
	}
}

func TestAuditRegressionWorkerStopInterruptNoTimeoutTelemetry(t *testing.T) {
	queue := testQueue(t, "stop-no-timeout")
	pullStarted := make(chan struct{}, 1)
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "PULLB" {
			select {
			case pullStarted <- struct{}{}:
			default:
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	recorder := &telemetryRecorder{}
	worker := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		PollTimeoutMs:    5000,
		DisableHeartbeat: true,
		OnEvent:          recorder.record,
	})
	done := runInBackground(worker)
	awaitClosed(t, pullStarted, 2*time.Second, "PULLB start")
	worker.Stop()
	awaitClosed(t, done, 1*time.Second, "worker stop")

	if recorder.has("timeout") {
		t.Fatalf("graceful Worker.Stop() misclassified interrupted PULLB as timeout telemetry: %+v", recorder.events)
	}

	// Deterministic net.Pipe() check: SetReadDeadline(time.Now()) inside interrupt()
	// synchronously produces a timeout error on Read before Close(); Connection must
	// still classify it as *ConnectionError with zero "timeout" telemetry!
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	go func() { _ = readAndDiscardFrame(serverConn) }()

	pipeRec := &telemetryRecorder{}
	pipeConn := &Connection{
		opts:         Options{CommandTimeout: 5 * time.Second, OnEvent: pipeRec.record}.withDefaults(),
		conn:         clientConn,
		activeConn:   clientConn,
		hasConnected: true,
	}
	pipeConn.connected.Store(true)
	pipeConn.generation.Store(0)

	callErr := make(chan error, 1)
	go func() {
		_, err := pipeConn.CallTimeout(map[string]any{"cmd": "PULLB"}, 5*time.Second)
		callErr <- err
	}()
	time.Sleep(25 * time.Millisecond)
	pipeConn.interrupt()

	select {
	case err := <-callErr:
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("interrupted net.Pipe got %T (%v), want *ConnectionError", err, err)
		}
		if pipeRec.has("timeout") {
			t.Fatalf("interrupted net.Pipe emitted timeout telemetry: %+v", pipeRec.events)
		}
	case <-time.After(time.Second):
		t.Fatal("interrupted net.Pipe call did not unblock")
	}
}

type customPanicSentinel struct{ code int }

func (e *customPanicSentinel) Error() string { return fmt.Sprintf("custom-%d", e.code) }

func TestAuditRegressionPanicErrorUnwrapPreservesCause(t *testing.T) {
	queue := testQueue(t, "panic-unwrap")
	if _, err := queue.Add("p", nil, JobOptions{"attempts": 1}); err != nil {
		t.Fatal(err)
	}
	sentinel := &customPanicSentinel{code: 42}

	failedErr := make(chan error, 1)
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		panic(fmt.Errorf("processor boom: %w", sentinel))
	}, WorkerOptions{
		Host: "127.0.0.1", Port: shared.port, PollTimeoutMs: 50, DisableHeartbeat: true,
	})
	worker.On("failed", func(args ...any) {
		if len(args) >= 2 {
			if err, ok := args[1].(error); ok {
				select {
				case failedErr <- err:
				default:
				}
			}
		}
	})
	done := runInBackground(worker)
	defer func() {
		worker.Stop()
		awaitClosed(t, done, 3*time.Second, "worker stop")
	}()

	select {
	case err := <-failedErr:
		if !errors.Is(err, sentinel) {
			t.Fatalf("errors.Is(panicErr, sentinel) = false for %T (%v)", err, err)
		}
		var target *customPanicSentinel
		if !errors.As(err, &target) || target.code != 42 {
			t.Fatalf("errors.As(panicErr, *customPanicSentinel) failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("failed event never emitted")
	}
}

func TestAuditRegressionSafeRegisterNoGenerationTOCTOU(t *testing.T) {
	var registers atomic.Int64
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "RegisterWorker" {
			registers.Add(1)
			return proxyAction{kind: proxyDelay, delay: 15 * time.Millisecond}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(uniqueName("toctou-reg"), func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host: "127.0.0.1", Port: proxy.port, DisableHeartbeat: true,
	})
	defer worker.Close()

	// Concurrent safeRegister calls must serialize via registerMu and issue a single RegisterWorker.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := worker.safeRegister(nil); err != nil {
				t.Errorf("safeRegister failed: %v", err)
			}
		}()
	}
	wg.Wait()
	if registers.Load() != 1 {
		t.Fatalf("concurrent safeRegister sent %d RegisterWorker commands, want 1", registers.Load())
	}
	if worker.registeredGenerationSnapshot() != 0 {
		t.Fatalf("registeredGeneration = %d, want 0", worker.registeredGenerationSnapshot())
	}

	// Simulate reconnect advancing generation to 1 without RegisterWorker:
	// registeredGeneration stays 0 (!= 1), so next safeRegister registers gen 1!
	worker.heartbeatConnection.Close()
	if err := worker.heartbeatConnection.EnsureConnected(); err != nil {
		t.Fatal(err)
	}
	if worker.heartbeatConnection.Generation() != 1 {
		t.Fatalf("reconnected generation = %d, want 1", worker.heartbeatConnection.Generation())
	}
	if worker.registeredGenerationSnapshot() == 1 {
		t.Fatal("unregistered generation 1 falsely marked registered")
	}
	if err := worker.safeRegister(nil); err != nil {
		t.Fatal(err)
	}
	if registers.Load() != 2 || worker.registeredGenerationSnapshot() != 1 {
		t.Fatalf("after reconnect: registers=%d registeredGen=%d, want 2 and 1",
			registers.Load(), worker.registeredGenerationSnapshot())
	}
}

func TestAuditRegressionWorkerRunDuplicateGuard(t *testing.T) {
	queue := testQueue(t, "dup-run")

	ready := make(chan struct{})
	worker := NewWorker(queue.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host: "127.0.0.1", Port: shared.port, PollTimeoutMs: 50, DisableHeartbeat: true,
	})
	worker.On("ready", func(...any) { close(ready) })

	firstErr := make(chan error, 1)
	go func() {
		firstErr <- worker.Run()
	}()
	awaitClosed(t, ready, 2*time.Second, "worker ready")

	dupErr := worker.Run()
	if !errors.Is(dupErr, ErrWorkerAlreadyRunning) {
		t.Fatalf("duplicate Run() error = %v, want ErrWorkerAlreadyRunning", dupErr)
	}
	var cmdErr *CommandError
	if !errors.As(dupErr, &cmdErr) {
		t.Fatalf("duplicate Run() error type = %T, want *CommandError", dupErr)
	}

	worker.Stop()
	select {
	case err := <-firstErr:
		if err != nil {
			t.Fatalf("first Run() returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first Run() did not exit after Stop")
	}
}

func TestAuditRegressionWorkerMoveToWaitingChildrenFalseStillAcksAndChangeDelaySkipsAck(t *testing.T) {
	queue := testQueue(t, "transition-unit")
	jWC, err := queue.Add("wc-false", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	jCD, err := queue.Add("cd-true", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var ackedIDs []string
	var mu sync.Mutex
	var hbSawChangeDelay atomic.Bool
	changeDelayPaused := make(chan struct{})
	releaseChangeDelay := make(chan struct{})

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "MoveToWaitingChildren":
			// Simulate broker reporting moved=false (no waiting children): job stays active and must still ACK.
			return proxyAction{kind: proxyReply, reply: map[string]any{"ok": true, "data": map[string]any{"moved": false}}}
		case "JobHeartbeatB":
			for _, id := range asSlice(req["ids"]) {
				if asString(id) == jCD.ID() {
					hbSawChangeDelay.Store(true)
				}
			}
		case "ACK":
			mu.Lock()
			ackedIDs = append(ackedIDs, asString(req["id"]))
			mu.Unlock()
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	var completed atomic.Int64
	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		if job.ID() == jWC.ID() {
			moved, err := job.MoveToWaitingChildren()
			if err != nil || moved {
				return nil, fmt.Errorf("unexpected MoveToWaitingChildren: moved=%v err=%v", moved, err)
			}
			return "still-ack", nil
		}
		if err := job.ChangeDelay(5000); err != nil {
			return nil, err
		}
		close(changeDelayPaused)
		<-releaseChangeDelay
		return nil, nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		Concurrency:        2,
		PollTimeoutMs:      50,
		HeartbeatIntervalS: 0.015,
	})
	worker.On("completed", func(...any) { completed.Add(1) })
	done := runInBackground(worker)

	awaitClosed(t, changeDelayPaused, 2*time.Second, "ChangeDelay completed")
	// Reset flag after transition and let several heartbeat ticks fire while processor is paused.
	hbSawChangeDelay.Store(false)
	time.Sleep(60 * time.Millisecond)
	sawAfterTransition := hbSawChangeDelay.Load()
	close(releaseChangeDelay)

	if !waitUntil(t, 2*time.Second, func() bool { return completed.Load() == 1 }) {
		worker.Stop()
		awaitClosed(t, done, 2*time.Second, "worker stop")
		t.Fatal("wc-false job was not ACKed")
	}
	worker.Stop()
	awaitClosed(t, done, 2*time.Second, "worker stop")

	if sawAfterTransition {
		t.Fatal("JobHeartbeatB kept renewing lease for job after successful ChangeDelay")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ackedIDs) != 1 || ackedIDs[0] != jWC.ID() {
		t.Fatalf("ackedIDs = %v, want [%s] only (cd-true must skip ACK)", ackedIDs, jWC.ID())
	}
	if state, err := queue.GetState(jCD.ID()); err != nil || state != "delayed" {
		t.Fatalf("cd-true broker state = (%q, %v), want delayed", state, err)
	}
}

func TestAuditRegressionWorkerBackoffJitterAndDefaultWorkerIDCap(t *testing.T) {
	base := 100 * time.Millisecond
	minBound := 80 * time.Millisecond
	maxBound := 120 * time.Millisecond
	seen := map[time.Duration]bool{}
	for range 200 {
		got := jitteredDuration(base)
		if got < minBound || got > maxBound {
			t.Fatalf("jitteredDuration(%v) = %v outside [%v, %v]", base, got, minBound, maxBound)
		}
		seen[got] = true
	}
	if len(seen) < 2 {
		t.Fatalf("jitteredDuration produced constant output: %v", seen)
	}

	asciiID := defaultWorkerID(strings.Repeat("a", 400), 12345, 0xdeadbeef)
	if len(asciiID) > 256 || !strings.HasPrefix(asciiID, "go-") || !strings.HasSuffix(asciiID, "-12345-deadbeef") {
		t.Fatalf("ascii defaultWorkerID invalid: len=%d val=%q", len(asciiID), asciiID)
	}

	utf8ID := defaultWorkerID(strings.Repeat("é", 200), 99, 0x00000001)
	if len(utf8ID) > 256 || !utf8.ValidString(utf8ID) {
		t.Fatalf("utf8 defaultWorkerID invalid: len=%d valid=%v", len(utf8ID), utf8.ValidString(utf8ID))
	}
}

func TestAuditRegressionWorkerCloseUnblocksHungHeartbeatDuringRegister(t *testing.T) {
	t.Run("idle inFlight==0 blackholed Heartbeat with pollOnce queued on safeRegister", func(t *testing.T) {
		queue := testQueue(t, "hung-hb-reg-idle")
		hbArrived := make(chan struct{}, 1)
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "Heartbeat" {
				select {
				case hbArrived <- struct{}{}:
				default:
				}
				return proxyAction{kind: proxyHold}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		worker := NewWorker(queue.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
			Host:               "127.0.0.1",
			Port:               proxy.port,
			PollTimeoutMs:      10,
			HeartbeatIntervalS: 0.015,
		})
		worker.heartbeatConnection.opts.CommandTimeout = 5 * time.Second
		done := runInBackground(worker)
		awaitClosed(t, hbArrived, 2*time.Second, "blackholed Heartbeat arrival")

		// Force next pollOnce to enter safeRegister(w.stopCh) and block on heartbeatConnection.mu.
		worker.invalidateRegistration()
		if !waitUntil(t, 2*time.Second, func() bool {
			if worker.registerMu.TryLock() {
				worker.registerMu.Unlock()
				return false
			}
			return true
		}) {
			worker.Close()
			t.Fatal("pollOnce never queued on safeRegister(w.stopCh)")
		}

		started := time.Now()
		worker.Close()
		elapsed := time.Since(started)
		if elapsed >= 500*time.Millisecond {
			t.Fatalf("Close() stalled %v waiting on hung Heartbeat while inFlight==0, want < 500ms", elapsed)
		}
		awaitClosed(t, done, 500*time.Millisecond, "Run exit after Close")
	})

	t.Run("active job drains then unblocks hung Heartbeat with pollOnce queued on safeRegister", func(t *testing.T) {
		queue := testQueue(t, "hung-hb-reg-active")
		if _, err := queue.Add("work", nil, nil); err != nil {
			t.Fatal(err)
		}
		hbArrived := make(chan struct{}, 1)
		jobStarted := make(chan struct{})
		releaseJob := make(chan struct{})

		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "Heartbeat" {
				select {
				case hbArrived <- struct{}{}:
				default:
				}
				return proxyAction{kind: proxyHold}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		worker := NewWorker(queue.Name, func(*Job) (any, error) {
			close(jobStarted)
			<-releaseJob
			return "done", nil
		}, WorkerOptions{
			Host:               "127.0.0.1",
			Port:               proxy.port,
			Concurrency:        2,
			PollTimeoutMs:      10,
			HeartbeatIntervalS: 0.015,
		})
		worker.heartbeatConnection.opts.CommandTimeout = 5 * time.Second
		done := runInBackground(worker)
		awaitClosed(t, jobStarted, 2*time.Second, "active job start")
		awaitClosed(t, hbArrived, 2*time.Second, "blackholed Heartbeat arrival")

		worker.invalidateRegistration()
		if !waitUntil(t, 2*time.Second, func() bool {
			if worker.registerMu.TryLock() {
				worker.registerMu.Unlock()
				return false
			}
			return true
		}) {
			close(releaseJob)
			worker.Close()
			t.Fatal("pollOnce never queued on safeRegister(w.stopCh)")
		}

		closeDone := make(chan struct{})
		go func() {
			worker.Close()
			close(closeDone)
		}()
		select {
		case <-closeDone:
			t.Fatal("Close() returned before active job finished")
		case <-time.After(40 * time.Millisecond):
		}

		releasedAt := time.Now()
		close(releaseJob)
		awaitClosed(t, closeDone, 500*time.Millisecond, "Close() after active job finished")
		if elapsed := time.Since(releasedAt); elapsed >= 500*time.Millisecond {
			t.Fatalf("Close() stalled %v after active job finished, want < 500ms", elapsed)
		}
		awaitClosed(t, done, 500*time.Millisecond, "Run exit after Close")
	})
}

func TestAuditRegressionWorkerCloseKeepsActiveLeaseHeartbeatsAlive(t *testing.T) {
	queue := testQueue(t, "drain-keep-hb")
	added, err := queue.Add("work", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var closing atomic.Bool
	var drainJobHBs atomic.Int64
	var postCloseHBs atomic.Int64
	var closed atomic.Bool
	jobStarted := make(chan struct{})
	releaseJob := make(chan struct{})

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "Heartbeat":
			if closed.Load() {
				postCloseHBs.Add(1)
			}
		case "JobHeartbeatB":
			if closed.Load() {
				postCloseHBs.Add(1)
			}
			ids := asSlice(req["ids"])
			tokens := asSlice(req["tokens"])
			if closing.Load() && len(ids) == 1 && asString(ids[0]) == added.ID() && len(tokens) == 1 && asString(tokens[0]) != "" {
				drainJobHBs.Add(1)
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	initialRenewal := make(chan struct{})
	var initialRenewalOnce sync.Once
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		close(jobStarted)
		<-releaseJob
		return "drained", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		PollTimeoutMs:      30,
		HeartbeatIntervalS: 0.015,
	})
	worker.On("locksRenewed", func(...any) { initialRenewalOnce.Do(func() { close(initialRenewal) }) })
	done := runInBackground(worker)
	awaitClosed(t, jobStarted, 2*time.Second, "job start")
	// Wait for one broker lease renewal before Close() disconnects the PULLB socket,
	// so server clientTracking keeps the renewed delivery leased while draining.
	awaitClosed(t, initialRenewal, 2*time.Second, "initial lease renewal")

	closing.Store(true)
	closeDone := make(chan struct{})
	go func() {
		worker.Close()
		close(closeDone)
	}()

	if !waitUntil(t, 2*time.Second, func() bool { return drainJobHBs.Load() >= 3 }) {
		close(releaseJob)
		awaitClosed(t, closeDone, 2*time.Second, "Close cleanup")
		t.Fatalf("expected >= 3 JobHeartbeatB renewals during graceful Close(), got %d", drainJobHBs.Load())
	}
	select {
	case <-closeDone:
		t.Fatal("Close() returned prematurely while active job was still running")
	default:
	}

	close(releaseJob)
	awaitClosed(t, closeDone, 2*time.Second, "graceful Close completion")
	closed.Store(true)
	awaitClosed(t, done, 2*time.Second, "Run exit")
	time.Sleep(50 * time.Millisecond)

	if postCloseHBs.Load() != 0 {
		t.Fatalf("received %d heartbeats after Close() returned, want 0", postCloseHBs.Load())
	}
	assertSingleHeartbeatConnectionFencing(t, worker, proxy.Commands())
}
