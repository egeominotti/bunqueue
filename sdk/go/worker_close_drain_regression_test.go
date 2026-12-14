package bunqueue

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerCloseKeepsUnrenewedLeaseAliveUntilDrainCompletes(t *testing.T) {
	queue := testQueue(t, "close-drain-unrenewed")
	added, err := queue.Add("work", map[string]any{"step": 1}, nil)
	if err != nil {
		t.Fatal(err)
	}

	jobStarted := make(chan struct{})
	releaseJob := make(chan struct{})
	var startOnce sync.Once
	var worker1Runs atomic.Int64
	var worker1Completed atomic.Int64
	var worker1Errors atomic.Int64
	var worker2Runs atomic.Int64

	worker1 := NewWorker(queue.Name, func(job *Job) (any, error) {
		worker1Runs.Add(1)
		startOnce.Do(func() { close(jobStarted) })
		<-releaseJob
		return "worker1-ok", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             shared.port,
		Concurrency:      1,
		PollTimeoutMs:    5000,
		DisableHeartbeat: true,
	})
	worker1.On("completed", func(...any) { worker1Completed.Add(1) })
	worker1.On("error", func(...any) { worker1Errors.Add(1) })
	done1 := runInBackground(worker1)
	defer func() {
		select {
		case <-releaseJob:
		default:
			close(releaseJob)
		}
		worker1.Close()
		awaitClosed(t, done1, 5*time.Second, "worker1 cleanup")
	}()

	awaitClosed(t, jobStarted, 3*time.Second, "worker1 job start")

	// Trigger graceful Close() immediately while renewalCount === 0 (heartbeats disabled).
	closeDone := make(chan struct{})
	go func() {
		worker1.Close()
		close(closeDone)
	}()
	if !waitUntil(t, 2*time.Second, func() bool { return worker1.isStopped() }) {
		t.Fatal("worker1 never marked stopped")
	}

	// Start a competing worker on the same queue: the broker MUST NOT have released
	// the unrenewed delivery when worker1.Close() started draining.
	worker2 := NewWorker(queue.Name, func(*Job) (any, error) {
		worker2Runs.Add(1)
		return "worker2-stole", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             shared.port,
		Concurrency:      1,
		PollTimeoutMs:    50,
		DisableHeartbeat: true,
	})
	done2 := runInBackground(worker2)
	defer func() {
		worker2.Close()
		awaitClosed(t, done2, 3*time.Second, "worker2 cleanup")
	}()

	time.Sleep(180 * time.Millisecond)

	if stolen := worker2Runs.Load(); stolen != 0 {
		t.Fatalf("competing worker stole and executed draining job %d time(s) because Close() dropped PULLB socket early", stolen)
	}
	state, err := queue.GetState(added.ID())
	if err != nil {
		t.Fatal(err)
	}
	if state != "active" {
		t.Fatalf("draining job state = %q while processor still running, want \"active\"", state)
	}
	select {
	case <-closeDone:
		t.Fatal("Close() returned before active job finished draining")
	default:
	}

	close(releaseJob)
	awaitClosed(t, closeDone, 3*time.Second, "worker1 graceful Close completion")
	awaitClosed(t, done1, 3*time.Second, "worker1 Run exit")

	if worker1Runs.Load() != 1 || worker1Completed.Load() != 1 || worker1Errors.Load() != 0 {
		t.Fatalf("worker1 runs=%d completed=%d errors=%d, want 1/1/0",
			worker1Runs.Load(), worker1Completed.Load(), worker1Errors.Load())
	}
	if worker2Runs.Load() != 0 {
		t.Fatalf("worker2 unexpectedly ran %d time(s), want 0", worker2Runs.Load())
	}
	finalState, err := queue.GetState(added.ID())
	if err != nil {
		t.Fatal(err)
	}
	if finalState != "completed" {
		t.Fatalf("final job state = %q, want \"completed\"", finalState)
	}
	res, err := queue.GetResult(added.ID())
	if err != nil {
		t.Fatal(err)
	}
	if res != "worker1-ok" {
		t.Fatalf("final job result = %v, want \"worker1-ok\"", res)
	}
	counts, err := queue.GetJobCounts()
	if err != nil {
		t.Fatal(err)
	}
	if counts["active"] != 0 || counts["waiting"] != 0 || counts["completed"] != 1 {
		t.Fatalf("queue counts = %+v, want active=0 waiting=0 completed=1", counts)
	}
}

func TestWorkerCloseInterruptsBlockedLongPollImmediatelyAfterDrainCompletes(t *testing.T) {
	queue := testQueue(t, "close-drain-longpoll")
	added, err := queue.Add("work", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var pullCount atomic.Int64
	secondPullInFlight := make(chan struct{})
	var secondPullOnce sync.Once
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "PULLB" && pullCount.Add(1) == 2 {
			secondPullOnce.Do(func() { close(secondPullInFlight) })
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	jobStarted := make(chan struct{})
	releaseJob := make(chan struct{})
	var startOnce sync.Once
	var completed atomic.Int64
	recorder := &telemetryRecorder{}

	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		startOnce.Do(func() { close(jobStarted) })
		<-releaseJob
		return "drained-longpoll", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      2,
		PollTimeoutMs:    30_000,
		DisableHeartbeat: true,
		OnEvent:          recorder.record,
	})
	worker.On("completed", func(...any) { completed.Add(1) })
	done := runInBackground(worker)
	defer func() {
		select {
		case <-releaseJob:
		default:
			close(releaseJob)
		}
		worker.Close()
		awaitClosed(t, done, 5*time.Second, "worker cleanup")
	}()

	awaitClosed(t, jobStarted, 3*time.Second, "job1 start")
	awaitClosed(t, secondPullInFlight, 3*time.Second, "second PULLB blocked in 30s long-poll")
	// Give the broker a moment to block inside the 30s PULLB wait before calling Close().
	time.Sleep(30 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		worker.Close()
		close(closeDone)
	}()
	if !waitUntil(t, 2*time.Second, func() bool { return worker.isStopped() }) {
		t.Fatal("worker never marked stopped")
	}

	// While job 1 is still active, the broker must NOT have requeued it.
	time.Sleep(100 * time.Millisecond)
	state, err := queue.GetState(added.ID())
	if err != nil {
		t.Fatal(err)
	}
	if state != "active" {
		t.Fatalf("job state during drain = %q, want \"active\"", state)
	}
	select {
	case <-closeDone:
		t.Fatal("Close() returned before active job finished")
	default:
	}

	releasedAt := time.Now()
	close(releaseJob)
	awaitClosed(t, closeDone, 2*time.Second, "Close() after drain completes")
	elapsed := time.Since(releasedAt)
	if elapsed >= 1*time.Second {
		t.Fatalf("Close() took %v after drain finished (likely waited for 30s PULLB), want < 1s", elapsed)
	}
	awaitClosed(t, done, 2*time.Second, "Run exit after Close")

	if completed.Load() != 1 {
		t.Fatalf("completed = %d, want 1", completed.Load())
	}
	if recorder.has("timeout") {
		t.Fatalf("post-drain interrupt emitted unexpected timeout telemetry: %+v", recorder.events)
	}
	finalState, err := queue.GetState(added.ID())
	if err != nil {
		t.Fatal(err)
	}
	if finalState != "completed" {
		t.Fatalf("final job state = %q, want \"completed\"", finalState)
	}
}

func TestWorkerCloseReleasesLatePulledBatchWithoutExecutingAfterStop(t *testing.T) {
	queue := testQueue(t, "close-late-pullb")
	job1, err := queue.Add("first", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var pullCount atomic.Int64
	secondPullInFlight := make(chan struct{})
	var secondPullOnce sync.Once
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "PULLB" && pullCount.Add(1) == 2 {
			secondPullOnce.Do(func() { close(secondPullInFlight) })
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	job1Started := make(chan struct{})
	releaseJob1 := make(chan struct{})
	var startOnce sync.Once
	var worker1Job1Runs atomic.Int64
	var worker1OtherRuns atomic.Int64

	worker1 := NewWorker(queue.Name, func(job *Job) (any, error) {
		if job.ID() == job1.ID() {
			worker1Job1Runs.Add(1)
			startOnce.Do(func() { close(job1Started) })
			<-releaseJob1
			return "job1-by-worker1", nil
		}
		worker1OtherRuns.Add(1)
		return "unexpected-late-exec", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      2,
		PollTimeoutMs:    5000,
		DisableHeartbeat: true,
	})
	done1 := runInBackground(worker1)
	defer func() {
		select {
		case <-releaseJob1:
		default:
			close(releaseJob1)
		}
		worker1.Close()
		awaitClosed(t, done1, 5*time.Second, "worker1 cleanup")
	}()

	awaitClosed(t, job1Started, 3*time.Second, "job1 start")
	awaitClosed(t, secondPullInFlight, 3*time.Second, "second PULLB in flight")
	time.Sleep(30 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		worker1.Close()
		close(closeDone)
	}()
	if !waitUntil(t, 2*time.Second, func() bool { return worker1.isStopped() }) {
		t.Fatal("worker1 never marked stopped")
	}

	// Push job2 while worker1 is stopped and draining job1: broker fulfills the already-open PULLB
	// with job2. worker1 MUST NOT execute job2 and must release it back to waiting so worker2 runs it.
	job2, err := queue.Add("second", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var worker2Job2Done atomic.Int64
	var worker2Job1Runs atomic.Int64
	worker2 := NewWorker(queue.Name, func(job *Job) (any, error) {
		if job.ID() == job1.ID() {
			worker2Job1Runs.Add(1)
		}
		return "by-worker2", nil
	}, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             shared.port,
		Concurrency:      1,
		PollTimeoutMs:    50,
		DisableHeartbeat: true,
	})
	worker2.On("completed", func(args ...any) {
		if len(args) > 0 {
			if j, ok := args[0].(*Job); ok && j.ID() == job2.ID() {
				worker2Job2Done.Add(1)
			}
		}
	})
	done2 := runInBackground(worker2)
	defer func() {
		worker2.Close()
		awaitClosed(t, done2, 3*time.Second, "worker2 cleanup")
	}()

	// Even while job1 is STILL blocked on worker1, job2 must be released and completed by worker2.
	if !waitUntil(t, 3*time.Second, func() bool { return worker2Job2Done.Load() == 1 }) {
		st, _ := queue.GetState(job2.ID())
		t.Fatalf("late-pulled job2 was not released for worker2 while worker1 drained job1 (state=%q worker1OtherRuns=%d)",
			st, worker1OtherRuns.Load())
	}
	if worker1OtherRuns.Load() != 0 {
		t.Fatalf("stopped worker1 executed late-pulled job2 %d time(s), want 0", worker1OtherRuns.Load())
	}
	if worker2Job1Runs.Load() != 0 {
		t.Fatalf("worker2 stole draining job1 %d time(s), want 0", worker2Job1Runs.Load())
	}

	close(releaseJob1)
	awaitClosed(t, closeDone, 3*time.Second, "worker1 Close after job1")
	awaitClosed(t, done1, 3*time.Second, "worker1 Run exit")

	if worker1Job1Runs.Load() != 1 || worker1OtherRuns.Load() != 0 {
		t.Fatalf("worker1 runs: job1=%d other=%d, want 1/0", worker1Job1Runs.Load(), worker1OtherRuns.Load())
	}
	if st1, err := queue.GetState(job1.ID()); err != nil || st1 != "completed" {
		t.Fatalf("job1 final state = (%q, %v), want completed", st1, err)
	}
	if st2, err := queue.GetState(job2.ID()); err != nil || st2 != "completed" {
		t.Fatalf("job2 final state = (%q, %v), want completed", st2, err)
	}
}

func TestWorkerCloseIdleInterruptsLongPollPromptly(t *testing.T) {
	queue := testQueue(t, "close-idle-longpoll")
	pullStarted := make(chan struct{})
	var pullOnce sync.Once
	proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
		if cmd == "PULLB" {
			pullOnce.Do(func() { close(pullStarted) })
		}
		return proxyAction{kind: proxyForward}
	}, nil)

	recorder := &telemetryRecorder{}
	worker := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		Concurrency:      2,
		PollTimeoutMs:    30_000,
		DisableHeartbeat: true,
		OnEvent:          recorder.record,
	})
	done := runInBackground(worker)
	awaitClosed(t, pullStarted, 3*time.Second, "idle PULLB start")
	time.Sleep(30 * time.Millisecond)

	started := time.Now()
	worker.Close()
	elapsed := time.Since(started)
	if elapsed >= 1*time.Second {
		t.Fatalf("idle Close() took %v on 30s PULLB, want < 1s", elapsed)
	}
	awaitClosed(t, done, 2*time.Second, "idle Run exit")
	if recorder.has("timeout") {
		t.Fatalf("idle Close() emitted timeout telemetry: %+v", recorder.events)
	}
}
