package bunqueue

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerAsyncAckPipelinesPullAndAckUnderLatency(t *testing.T) {
	queue := testQueue(t, "async-ack-pipeline")
	const totalJobs = 32
	entries := make([]BulkEntry, totalJobs)
	for i := range totalJobs {
		entries[i] = BulkEntry{Name: "pipe", Data: i}
	}
	ids, err := queue.AddBulk(entries)
	if err != nil {
		t.Fatal(err)
	}

	var ackBatchCalls, ackSingleCalls, maxAckBatch atomic.Int64
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "ACKB":
			ackBatchCalls.Add(1)
			n := int64(len(asSlice(req["ids"])))
			for {
				cur := maxAckBatch.Load()
				if n <= cur || maxAckBatch.CompareAndSwap(cur, n) {
					break
				}
			}
			return proxyAction{kind: proxyDelay, delay: 20 * time.Millisecond}
		case "ACK":
			ackSingleCalls.Add(1)
			return proxyAction{kind: proxyDelay, delay: 20 * time.Millisecond}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	var inFlight, maxInFlight, completed, workerErrs atomic.Int64
	allDone := make(chan struct{})
	var doneOnce sync.Once
	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		inFlight.Add(-1)
		return fmt.Sprintf("res-%d", asInt(job.Data())), nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      4,
		BatchSize:        4,
		PollTimeoutMs:    50,
		DisableHeartbeat: true,
	})
	worker.On("completed", func(...any) {
		if completed.Add(1) == totalJobs {
			doneOnce.Do(func() { close(allDone) })
		}
	})
	worker.On("error", func(...any) { workerErrs.Add(1) })

	started := time.Now()
	runDone := runInBackground(worker)
	select {
	case <-allDone:
	case <-time.After(5 * time.Second):
		worker.Close()
		awaitClosed(t, runDone, 3*time.Second, "worker close on timeout")
		t.Fatalf("only %d/%d jobs completed", completed.Load(), totalJobs)
	}
	elapsed := time.Since(started)
	worker.Close()
	awaitClosed(t, runDone, 3*time.Second, "worker close")

	t.Logf("32 pipelined jobs (20ms ACKB delay, Concurrency=4): elapsed=%v ackb=%d ack=%d maxBatch=%d maxProc=%d",
		elapsed, ackBatchCalls.Load(), ackSingleCalls.Load(), maxAckBatch.Load(), maxInFlight.Load())
	// Sync ACK would serialize 8 waves * 20ms >= 160ms; decoupled async ACK coalesces & pipelines!
	if workerErrs.Load() != 0 {
		t.Fatalf("unexpected worker errors: %d", workerErrs.Load())
	}
	if maxInFlight.Load() > 4 {
		t.Fatalf("processor concurrency exceeded bound: maxInFlight=%d, want <= 4", maxInFlight.Load())
	}
	if maxAckBatch.Load() <= 4 {
		t.Fatalf("async ACK did not coalesce across pipelined waves: maxAckBatch=%d, want > 4", maxAckBatch.Load())
	}
	if elapsed >= 150*time.Millisecond {
		t.Fatalf("pipelined 32 jobs took %v (>= 150ms), expected async ACK overlap", elapsed)
	}
	if res, err := queue.GetResult(ids[totalJobs-1]); err != nil || asString(res) != fmt.Sprintf("res-%d", totalJobs-1) {
		t.Fatalf("last job broker result = (%#v, %v)", res, err)
	}
}

func TestWorkerAsyncAckPendingBackpressureBoundsQueue(t *testing.T) {
	queue := testQueue(t, "async-ack-backpressure")
	const totalJobs = 160
	entries := make([]BulkEntry, totalJobs)
	for i := range totalJobs {
		entries[i] = BulkEntry{Name: "bp", Data: i}
	}
	if _, err := queue.AddBulk(entries); err != nil {
		t.Fatal(err)
	}

	ackGate := make(chan struct{})
	var gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(ackGate) }) }
	t.Cleanup(releaseGate)

	var firstAckBlocked sync.Once
	ackHit := make(chan struct{})
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "ACKB" || cmd == "ACK" {
			firstAckBlocked.Do(func() { close(ackHit) })
			<-ackGate
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	var processedCount, completedCount, workerErrs atomic.Int64
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		processedCount.Add(1)
		return "ok", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      4,
		BatchSize:        10,
		PollTimeoutMs:    30,
		DisableHeartbeat: true,
	})
	worker.On("completed", func(...any) { completedCount.Add(1) })
	worker.On("error", func(...any) { workerErrs.Add(1) })

	runDone := runInBackground(worker)
	defer func() {
		releaseGate()
		worker.Close()
		awaitClosed(t, runDone, 5*time.Second, "worker cleanup")
	}()

	awaitClosed(t, ackHit, 3*time.Second, "first ACK blocked at proxy")
	maxCap := worker.maxPendingAcks()
	if !waitUntil(t, 3*time.Second, func() bool {
		worker.mu.Lock()
		defer worker.mu.Unlock()
		return worker.slotReleasedCount >= maxCap && worker.freeSlotsLocked() == 0
	}) {
		worker.mu.Lock()
		sr, free := worker.slotReleasedCount, worker.freeSlotsLocked()
		worker.mu.Unlock()
		t.Fatalf("backpressure did not engage: slotReleased=%d maxCap=%d free=%d proc=%d", sr, maxCap, free, processedCount.Load())
	}

	// Give the pull loop time to verify it stays paused under backpressure.
	time.Sleep(60 * time.Millisecond)
	if got := processedCount.Load(); got > int64(maxCap) {
		t.Fatalf("processed %d jobs while ACKs blocked (exceeded maxPendingAcks=%d)", got, maxCap)
	}

	releaseGate()
	if !waitUntil(t, 5*time.Second, func() bool { return completedCount.Load() == totalJobs }) {
		t.Fatalf("only %d/%d completed after releasing ACK gate (errs=%d)", completedCount.Load(), totalJobs, workerErrs.Load())
	}
	worker.Close()
	awaitClosed(t, runDone, 3*time.Second, "worker close")

	worker.mu.Lock()
	leftActive, leftReleased := len(worker.active), worker.slotReleasedCount
	worker.mu.Unlock()
	if leftActive != 0 || leftReleased != 0 || workerErrs.Load() != 0 {
		t.Fatalf("post-close state active=%d slotReleased=%d errs=%d, want 0/0/0", leftActive, leftReleased, workerErrs.Load())
	}
}

func TestWorkerClosePreservesLeaseDuringAsyncAckAndInterruptsLongPoll(t *testing.T) {
	queue := testQueue(t, "async-ack-close-drain")
	added, err := queue.Add("slow-ack", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	ackArrived := make(chan struct{})
	ackRelease := make(chan struct{})
	var ackOnce, releaseOnce sync.Once
	unlockAck := func() { releaseOnce.Do(func() { close(ackRelease) }) }
	t.Cleanup(unlockAck)

	var pullCount atomic.Int64
	secondPullInFlight := make(chan struct{})
	var secondPullOnce sync.Once
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "PULLB" && pullCount.Add(1) == 2 {
			secondPullOnce.Do(func() { close(secondPullInFlight) })
		}
		if cmd == "ACK" || cmd == "ACKB" {
			ackOnce.Do(func() { close(ackArrived) })
			<-ackRelease
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	jobStarted := make(chan struct{})
	jobRelease := make(chan struct{})
	var startOnce, jobRelOnce sync.Once
	unlockJob := func() { jobRelOnce.Do(func() { close(jobRelease) }) }
	t.Cleanup(unlockJob)

	var evMu sync.Mutex
	var events []string
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		startOnce.Do(func() { close(jobStarted) })
		<-jobRelease
		return "async-drained", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      2,
		PollTimeoutMs:    30_000,
		DisableHeartbeat: true,
	})
	worker.On("completed", func(...any) {
		evMu.Lock()
		events = append(events, "completed")
		evMu.Unlock()
	})
	worker.On("closed", func(...any) {
		evMu.Lock()
		events = append(events, "closed")
		evMu.Unlock()
	})
	runDone := runInBackground(worker)
	defer func() {
		unlockJob()
		unlockAck()
		worker.Close()
		awaitClosed(t, runDone, 5*time.Second, "cleanup")
	}()

	awaitClosed(t, jobStarted, 3*time.Second, "job start")
	awaitClosed(t, secondPullInFlight, 3*time.Second, "second 30s PULLB")
	time.Sleep(25 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		worker.Close()
		close(closeDone)
	}()
	if !waitUntil(t, 2*time.Second, func() bool { return worker.isStopped() }) {
		t.Fatal("worker did not stop")
	}

	// Finish processor while async ACK stays blocked at proxy: unrenewed lease MUST remain active!
	unlockJob()
	awaitClosed(t, ackArrived, 3*time.Second, "async ACK reached proxy")
	time.Sleep(60 * time.Millisecond)

	select {
	case <-closeDone:
		t.Fatal("Close() returned while async ACK was still in flight")
	default:
	}
	if st, err := queue.GetState(added.ID()); err != nil || st != "active" {
		t.Fatalf("job state while async ACK in flight = (%q, %v), want active (PULLB closed early?)", st, err)
	}

	releasedAt := time.Now()
	unlockAck()
	awaitClosed(t, closeDone, 2*time.Second, "Close() after async ACK settled")
	if elapsed := time.Since(releasedAt); elapsed >= time.Second {
		t.Fatalf("Close() took %v after async ACK settled (30s PULLB not interrupted?)", elapsed)
	}
	awaitClosed(t, runDone, 2*time.Second, "Run exit")

	evMu.Lock()
	gotEvents := append([]string(nil), events...)
	evMu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0] != "completed" || gotEvents[1] != "closed" {
		t.Fatalf("event ordering = %v, want [completed closed]", gotEvents)
	}
	if st, err := queue.GetState(added.ID()); err != nil || st != "completed" {
		t.Fatalf("final broker state = (%q, %v), want completed", st, err)
	}
}

func TestWorkerAsyncAckRaceStressWithRetriesFallbackIgnoredAndKeepJobs(t *testing.T) {
	oldRetry := terminalRetryBackoff
	terminalRetryBackoff = []time.Duration{2 * time.Millisecond, 2 * time.Millisecond}
	defer func() { terminalRetryBackoff = oldRetry }()

	queue := testQueue(t, "async-ack-race")
	const totalJobs = 48
	entries := make([]BulkEntry, totalJobs)
	for i := range totalJobs {
		entries[i] = BulkEntry{
			Name: fmt.Sprintf("stress-%d", i),
			Data: map[string]any{"idx": i},
			Opts: JobOptions{"attempts": 1},
		}
	}
	ids, err := queue.AddBulk(entries)
	if err != nil {
		t.Fatal(err)
	}
	staleIdx := 5
	staleID := ids[staleIdx]

	var transientInjected atomic.Int64
	var permanentInjected atomic.Bool
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		switch cmd {
		case "ACKB":
			if transientInjected.Add(1) == 1 {
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "PostgreSQL operation queue is saturated"}}
			}
			for _, rawID := range asSlice(req["ids"]) {
				if asString(rawID) == staleID && permanentInjected.CompareAndSwap(false, true) {
					return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid or expired lock token for job " + staleID}}
				}
			}
		case "ACK":
			if asString(req["id"]) == staleID {
				return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid or expired lock token for job " + staleID}}
			}
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	var completed, failed, errEvents, transitioned atomic.Int64
	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		idx := asInt(asMap(job.Data())["idx"])
		switch {
		case idx == 10:
			return nil, errors.New("intentional fail")
		case idx == 11:
			panic("intentional panic")
		case idx == 12:
			if err := job.MoveToDelayed(60_000); err != nil {
				return nil, err
			}
			transitioned.Add(1)
			return nil, nil
		default:
			if idx%4 == 0 {
				return nil, nil
			}
			return fmt.Sprintf("ok-%d", idx), nil
		}
	}, WorkerOptions{
		Host:               "127.0.0.1",
		Port:               proxy.port,
		Concurrency:        8,
		BatchSize:          8,
		PollTimeoutMs:      30,
		HeartbeatIntervalS: 0.05,
		RemoveOnComplete:   KeepJobsCount(20),
	})
	worker.On("completed", func(...any) { completed.Add(1) })
	worker.On("failed", func(...any) { failed.Add(1) })
	worker.On("error", func(args ...any) {
		if len(args) > 0 {
			if e, ok := args[0].(error); ok && strings.Contains(e.Error(), staleID) {
				errEvents.Add(1)
			}
		}
	})

	runDone := runInBackground(worker)
	wantCompleted := int64(totalJobs - 4) // 1 stale + 1 fail + 1 panic + 1 delayed
	if !waitUntil(t, 10*time.Second, func() bool {
		return completed.Load() == wantCompleted && failed.Load() == 2 &&
			errEvents.Load() == 1 && transitioned.Load() == 1
	}) {
		worker.Close()
		awaitClosed(t, runDone, 3*time.Second, "worker close on timeout")
		t.Fatalf("stress mismatch: completed=%d/%d failed=%d/2 errs=%d/1 trans=%d/1",
			completed.Load(), wantCompleted, failed.Load(), errEvents.Load(), transitioned.Load())
	}
	worker.Close()
	awaitClosed(t, runDone, 3*time.Second, "worker close")

	worker.mu.Lock()
	remActive, remReleased, remPending := len(worker.active), worker.slotReleasedCount, len(worker.ackPending)
	worker.mu.Unlock()
	if remActive != 0 || remReleased != 0 || remPending != 0 {
		t.Fatalf("leaked worker state after Close: active=%d slotReleased=%d ackPending=%d", remActive, remReleased, remPending)
	}
}
