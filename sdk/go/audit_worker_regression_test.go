package bunqueue

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func awaitClosed(t *testing.T, ch <-chan struct{}, timeout time.Duration, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for %s", timeout, label)
	}
}

// assertSingleHeartbeatConnectionFencing verifies RegisterWorker, Heartbeat,
// JobHeartbeatB, and UnregisterWorker all traveled over the single
// heartbeatConnection socket (generation 0, contiguous unique reqIds go-1..go-N).
func assertSingleHeartbeatConnectionFencing(t *testing.T, w *Worker, cmds []map[string]any) {
	t.Helper()
	if gen := w.heartbeatConnection.Generation(); gen != 0 {
		t.Fatalf("heartbeatConnection generation = %d, want 0 (single fenced connection)", gen)
	}
	seenSeq := map[int]string{}
	var sawReg, sawHB, sawJobHB, sawUnreg bool
	for _, cmd := range cmds {
		name := asString(cmd["cmd"])
		switch name {
		case "RegisterWorker":
			sawReg = true
		case "Heartbeat":
			sawHB = true
		case "JobHeartbeatB":
			sawJobHB = true
		case "UnregisterWorker":
			sawUnreg = true
		default:
			continue
		}
		reqID := asString(cmd["reqId"])
		num, err := strconv.Atoi(strings.TrimPrefix(reqID, "go-"))
		if err != nil || !strings.HasPrefix(reqID, "go-") || num < 1 {
			t.Fatalf("fencing check: unexpected reqId %q on %s", reqID, name)
		}
		if prev, dup := seenSeq[num]; dup {
			t.Fatalf("fencing violation: %s and %s shared reqId %q from separate connections", prev, name, reqID)
		}
		seenSeq[num] = name
	}
	if !sawReg || !sawHB || !sawJobHB || !sawUnreg {
		t.Fatalf("fencing check missing commands: reg=%v hb=%v jobHB=%v unreg=%v",
			sawReg, sawHB, sawJobHB, sawUnreg)
	}
	for i := 1; i <= len(seenSeq); i++ {
		if _, ok := seenSeq[i]; !ok {
			t.Fatalf("fencing check: gap in heartbeatConnection reqId sequence at go-%d (seen=%v)", i, seenSeq)
		}
	}
}

func TestAuditRegressionWorkerRegisterHeartbeatUnregisterFencingAndJobHeartbeat(t *testing.T) {
	queue := testQueue(t, "fence-q")
	if _, err := queue.Add("work", nil, nil); err != nil {
		t.Fatal(err)
	}

	var jobHeartbeats atomic.Int64
	var failHeartbeatOnce atomic.Bool
	failHeartbeatOnce.Store(true)

	releaseJob := make(chan struct{})
	jobStarted := make(chan struct{})

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "Heartbeat":
			if failHeartbeatOnce.Swap(false) {
				// Simulate a single worker-level Heartbeat failure: JobHeartbeatB must still run!
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "temporary worker heartbeat error"}}
			}
		case "JobHeartbeatB":
			if len(asSlice(req["ids"])) > 0 {
				jobHeartbeats.Add(1)
			}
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
		worker.Stop()
		<-done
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

	assertSingleHeartbeatConnectionFencing(t, worker, proxy.Commands())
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
	queue := testQueue(t, "long-poll-stop")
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

	worker := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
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
		worker.Stop()
		<-done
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
	queue := testQueue(t, "drain-close")
	if _, err := queue.Add("work", nil, nil); err != nil {
		t.Fatal(err)
	}
	jobStarted := make(chan struct{})
	releaseJob := make(chan struct{})
	var heartbeatsDuringDrain atomic.Int64

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "JobHeartbeatB" {
			heartbeatsDuringDrain.Add(1)
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	var closedEvents atomic.Int64
	var jobFinished atomic.Bool
	initialRenewal := make(chan struct{})
	var initialRenewalOnce sync.Once
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		close(jobStarted)
		<-releaseJob
		jobFinished.Store(true)
		return "ok", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		PollTimeoutMs:      3000,
		HeartbeatIntervalS: 0.02,
	})
	worker.On("closed", func(...any) { closedEvents.Add(1) })
	worker.On("locksRenewed", func(...any) { initialRenewalOnce.Do(func() { close(initialRenewal) }) })

	runDone := make(chan struct{})
	go func() {
		worker.Run()
		close(runDone)
	}()

	select {
	case <-jobStarted:
	case <-time.After(2 * time.Second):
		worker.Stop()
		<-runDone
		t.Fatal("job did not start")
	}
	// Wait for one broker lease renewal before Close() disconnects the PULLB socket,
	// so server clientTracking keeps the renewed delivery leased while draining.
	awaitClosed(t, initialRenewal, 2*time.Second, "initial lease renewal")
	heartbeatsDuringDrain.Store(0)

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
		closeWG.Wait()
		t.Fatalf("heartbeats stopped during Close() drain: got %d", heartbeatsDuringDrain.Load())
	}
	if closedEvents.Load() != 0 {
		close(releaseJob)
		closeWG.Wait()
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
	queue := testQueue(t, "redelivery")
	added, err := queue.Add("x", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var renewedTokens []string
	var tok1, tok2 string
	var deliveryNum atomic.Int64
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	firstAcked := make(chan struct{})
	var firstAckedOnce sync.Once
	var releaseFirstOnce sync.Once
	var releaseSecondOnce sync.Once
	unlockAll := func() {
		releaseFirstOnce.Do(func() { close(releaseFirst) })
		releaseSecondOnce.Do(func() { close(releaseSecond) })
	}

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "JobHeartbeatB":
			mu.Lock()
			for _, tok := range asSlice(req["tokens"]) {
				renewedTokens = append(renewedTokens, asString(tok))
			}
			mu.Unlock()
		case "ACK":
			mu.Lock()
			first := tok1
			mu.Unlock()
			if first != "" && asString(req["token"]) == first {
				firstAckedOnce.Do(func() { close(firstAcked) })
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		if deliveryNum.Add(1) == 1 {
			mu.Lock()
			tok1 = job.Token
			mu.Unlock()
			close(firstStarted)
			<-releaseFirst
			return "first", nil
		}
		mu.Lock()
		tok2 = job.Token
		mu.Unlock()
		close(secondStarted)
		<-releaseSecond
		return "second", nil
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		Concurrency:        2,
		BatchSize:          1,
		PollTimeoutMs:      50,
		HeartbeatIntervalS: 0.02,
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
	mu.Lock()
	firstToken := tok1
	mu.Unlock()
	// Requeue the active job on the real broker so the worker's 2nd slot pulls a redelivery with a fresh lock token.
	if err := queue.MoveToWait(added.ID(), firstToken); err != nil {
		t.Fatalf("MoveToWait for redelivery failed: %v", err)
	}

	awaitClosed(t, secondStarted, 3*time.Second, "second delivery start")
	mu.Lock()
	secondToken := tok2
	mu.Unlock()
	if secondToken == "" || secondToken == firstToken {
		t.Fatalf("expected distinct redelivery token, got tok1=%q tok2=%q", firstToken, secondToken)
	}
	if free := worker.freeSlots(); free != 0 {
		t.Fatalf("with 2 active deliveries on Concurrency=2, freeSlots() = %d, want 0", free)
	}

	releaseFirstOnce.Do(func() { close(releaseFirst) })
	awaitClosed(t, firstAcked, 3*time.Second, "first delivery ACK")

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
			if tok == secondToken {
				return true
			}
		}
		return false
	}) {
		t.Fatal("older delivery finishJob deleted newer delivery token from active heartbeats")
	}
	if free := worker.freeSlots(); free != 1 {
		t.Fatalf("while second delivery is still active, freeSlots() = %d, want 1", free)
	}
	releaseSecondOnce.Do(func() { close(releaseSecond) })
	if !waitUntil(t, 3*time.Second, func() bool {
		state, _ := queue.GetState(added.ID())
		return state == "completed"
	}) {
		t.Fatal("second delivery did not complete on real broker")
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

			proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
				if cmd == "PULLB" {
					mu.Lock()
					if pullCmd == nil {
						pullCmd = req
					}
					mu.Unlock()
					pulledOnce.Do(func() { close(pulled) })
				}
				return proxyAction{kind: proxyForward}
			}, nil)

			worker := NewWorker(uniqueName("grp-wire"), func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             proxy.port,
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
		queue := testQueue(t, "ack-retry-q")
		job, err := queue.Add("t", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		var ackAttempts atomic.Int64
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "ACK" {
				n := ackAttempts.Add(1)
				if n == 1 {
					return proxyAction{kind: proxyDrop} // abrupt TCP drop
				}
				if n == 2 {
					return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "PostgreSQL operation queue is saturated"}}
				}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var completed, workerErrors atomic.Int64
		worker := NewWorker(queue.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
			Host: "127.0.0.1", Port: proxy.port, PollTimeoutMs: 50, DisableHeartbeat: true,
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
		if state, err := queue.GetState(job.ID()); err != nil || state != "completed" {
			t.Fatalf("broker job state = (%q, %v), want completed", state, err)
		}
	})

	t.Run("permanent FAIL fails fast without retry", func(t *testing.T) {
		queue := testQueue(t, "fail-perm-q")
		if _, err := queue.Add("t", nil, nil); err != nil {
			t.Fatal(err)
		}
		var failAttempts atomic.Int64
		proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
			if cmd == "FAIL" {
				failAttempts.Add(1)
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid lock token"}}
			}
			return proxyAction{kind: proxyForward}
		}, nil)

		var workerErrors atomic.Int64
		worker := NewWorker(queue.Name, func(*Job) (any, error) { return nil, errors.New("boom") }, WorkerOptions{
			Host: "127.0.0.1", Port: proxy.port, PollTimeoutMs: 50, DisableHeartbeat: true,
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
	queue := testQueue(t, "ack-nil-wrap")
	jNil, err := queue.Add("nil", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	jPanic, err := queue.Add("panic", nil, JobOptions{"attempts": 5})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var ackCmd, failCmd map[string]any

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "ACK":
			mu.Lock()
			ackCmd = req
			mu.Unlock()
		case "FAIL":
			mu.Lock()
			failCmd = req
			mu.Unlock()
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		if job.ID() == jNil.ID() {
			return nil, nil
		}
		panic(fmt.Errorf("outer context: %w", NewUnrecoverableError("poison")))
	}, WorkerOptions{
		Host: "127.0.0.1", Port: proxy.port, Concurrency: 2, PollTimeoutMs: 50, DisableHeartbeat: true,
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
	if state, err := queue.GetState(jPanic.ID()); err != nil || state != "failed" {
		t.Fatalf("unrecoverable panic job state = (%q, %v), want failed", state, err)
	}
}
