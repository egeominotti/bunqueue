package bunqueue

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuditRegressionE2ENilResultPersistedForGetResultAndFlowChildren(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "nil-result-e2e")
	var completed atomic.Int64
	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		if job.Name() == "child" {
			return nil, nil
		}
		return "parent-done", nil
	}, WorkerOptions{Port: shared.port, PollTimeoutMs: 200, DisableHeartbeat: true})
	worker.On("completed", func(...any) { completed.Add(1) })
	startWorker(t, worker)

	flow := NewFlowProducer(Options{Port: shared.port})
	defer flow.Close()
	node, err := flow.Add(FlowJob{
		Name:      "parent",
		QueueName: queue.Name,
		Children:  []FlowJob{{Name: "child", QueueName: queue.Name}},
	})
	if err != nil {
		t.Fatal(err)
	}
	childID := node.Children[0].Job.ID()
	parentID := node.Job.ID()

	if !waitUntil(t, 15*time.Second, func() bool { return completed.Load() >= 2 }) {
		t.Fatalf("flow jobs did not complete (completed=%d)", completed.Load())
	}

	// GetResult must see explicit persisted null (key present, nil value), not missing.
	resResp, err := queue.Connection.Call(map[string]any{"cmd": "GetResult", "id": childID})
	if err != nil {
		t.Fatal(err)
	}
	if val, present := resResp["result"]; !present || val != nil {
		t.Fatalf("GetResult for (nil, nil) processor: present=%v val=%#v resp=%#v", present, val, resResp)
	}

	childrenVals, err := queue.GetChildrenValues(parentID)
	if err != nil {
		t.Fatal(err)
	}
	childKey := queue.Name + ":" + childID
	if val, present := childrenVals[childKey]; !present || val != nil {
		t.Fatalf("GetChildrenValues missing nil child result for %q: present=%v val=%#v map=%#v", childKey, present, val, childrenVals)
	}
}

func TestAuditRegressionE2ELeaseBoundJobAndQueueControlMethods(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "lease-ctrl")

	// MoveToDelayed + ChangeDelay via Job with bound lock token.
	j1, err := queue.Add("delay-me", map[string]any{"step": 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pulled1, err := queue.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": queue.Name, "owner": "ctrl-test", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	activeJob1 := newJob(asMap(pulled1["job"]), queue.Connection, asString(pulled1["token"]))
	if activeJob1.ID() != j1.ID() || activeJob1.Token == "" {
		t.Fatalf("unexpected pulled job: id=%q token=%q", activeJob1.ID(), activeJob1.Token)
	}
	if err := activeJob1.MoveToDelayed(30_000); err != nil {
		t.Fatalf("Job.MoveToDelayed failed: %v", err)
	}
	if state, err := queue.GetState(j1.ID()); err != nil || state != "delayed" {
		t.Fatalf("after MoveToDelayed: state=%q err=%v", state, err)
	}
	if err := activeJob1.ChangeDelay(45_000); err != nil {
		t.Fatalf("Job.ChangeDelay failed: %v", err)
	}

	// MoveToWait via Job with bound lock token.
	j2, err := queue.Add("requeue-me", map[string]any{"step": 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pulled2, err := queue.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": queue.Name, "owner": "ctrl-test", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	activeJob2 := newJob(asMap(pulled2["job"]), queue.Connection, asString(pulled2["token"]))
	if activeJob2.ID() != j2.ID() {
		t.Fatalf("pulled wrong job: %q != %q", activeJob2.ID(), j2.ID())
	}
	if err := activeJob2.MoveToWait(); err != nil {
		t.Fatalf("Job.MoveToWait failed: %v", err)
	}
	if state, err := queue.GetState(j2.ID()); err != nil || state != "waiting" {
		t.Fatalf("after MoveToWait: state=%q err=%v", state, err)
	}

	// Discard via Queue with explicit token on active job.
	pulled3, err := queue.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": queue.Name, "owner": "ctrl-test", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	tok3 := asString(pulled3["token"])
	if err := queue.Discard(j2.ID(), tok3); err != nil {
		t.Fatalf("Queue.Discard with token failed: %v", err)
	}

	// MoveToWaitingChildren via Job with bound token.
	j3, err := queue.Add("wait-children", map[string]any{"step": 3}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pulled4, err := queue.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": queue.Name, "owner": "ctrl-test", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	activeJob3 := newJob(asMap(pulled4["job"]), queue.Connection, asString(pulled4["token"]))
	if activeJob3.ID() != j3.ID() {
		t.Fatalf("pulled wrong job: %q != %q", activeJob3.ID(), j3.ID())
	}
	moved, err := activeJob3.MoveToWaitingChildren()
	if err != nil || !moved {
		t.Fatalf("Job.MoveToWaitingChildren = (%v, %v), want (true, nil)", moved, err)
	}
	if state, err := queue.GetState(j3.ID()); err != nil || state != "waiting-children" {
		t.Fatalf("after MoveToWaitingChildren: state=%q err=%v", state, err)
	}
}

func TestAuditRegressionE2EGroupPullOptionsAndGroupMaxSize(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "grp-e2e")
	if _, err := queue.Add("g1", map[string]any{"n": 1}, JobOptions{
		"group": JobOptions{"id": "tenant-a", "maxSize": 1, "priority": 1},
	}); err != nil {
		t.Fatal(err)
	}
	// Second job in same group exceeding groupMaxSize=1 must be rejected by broker.
	if _, err := queue.Add("g2", map[string]any{"n": 2}, JobOptions{
		"groupId": "tenant-a", "groupMaxSize": 1,
	}); err == nil {
		t.Fatal("second job exceeding groupMaxSize=1 must be rejected by broker")
	}

	var completed atomic.Int64
	worker := NewWorker(queue.Name, func(*Job) (any, error) {
		return "ok", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    200,
		DisableHeartbeat: true,
		Group: &GroupPullOptions{
			Concurrency: 1,
			Limit:       &GroupRateLimit{Max: 10, Duration: 1000},
		},
	})
	worker.On("completed", func(...any) { completed.Add(1) })
	startWorker(t, worker)

	if !waitUntil(t, 10*time.Second, func() bool { return completed.Load() == 1 }) {
		t.Fatal("grouped job did not complete with WorkerOptions.Group")
	}
}

func TestAuditRegressionE2ERemoveActiveErrorsAndUpdateJobDataAnyAndWebhookQueue(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "rm-upd-wh")

	// UpdateJobData accepts scalar/nil/slice any values.
	j, err := queue.Add("upd", map[string]any{"a": 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.UpdateJobData(j.ID(), "scalar-data"); err != nil {
		t.Fatalf("UpdateJobData scalar failed: %v", err)
	}
	fetched, err := queue.GetJob(j.ID())
	if err != nil || fetched == nil || fetched.Data() != "scalar-data" {
		t.Fatalf("updated data = %#v / %v, want scalar-data", fetched, err)
	}

	// Pull makes job active: Remove MUST return an error, never (false, nil).
	if _, err := queue.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": queue.Name, "owner": "rm-owner", "timeout": 2000,
	}); err != nil {
		t.Fatal(err)
	}
	if removed, err := queue.Remove(j.ID()); err == nil || removed {
		t.Fatalf("Remove on active job = (%v, %v), want error", removed, err)
	}
	if removed, err := queue.Remove("does-not-exist-xyz"); err != nil || removed {
		t.Fatalf("Remove on missing job = (%v, %v), want (false, nil)", removed, err)
	}

	// AddWebhook scopes to queue.Name and forwards optional secret.
	whID, err := queue.AddWebhook("https://example.com/scoped", []string{"job.completed"}, "top-secret")
	if err != nil || whID == "" {
		t.Fatalf("AddWebhook with secret failed: id=%q err=%v", whID, err)
	}
	defer func() { _ = queue.RemoveWebhook(whID) }()
	hooks, err := queue.ListWebhooks()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, h := range hooks {
		if toIDString(h["id"]) == whID {
			found = true
			if asString(h["queue"]) != queue.Name {
				t.Fatalf("webhook queue = %q, want %q", asString(h["queue"]), queue.Name)
			}
		}
	}
	if !found {
		t.Fatalf("webhook %q not found in ListWebhooks", whID)
	}
}

func TestAuditRegressionWorkerHighContentionRunCloseRace(t *testing.T) {
	// Hammers concurrent Run() + Close() with fast heartbeats to prove zero
	// WaitGroup Add/Wait race or panic under -race.
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		if asString(cmd["cmd"]) == "PULLB" {
			return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
		}
		return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
	})
	for range 20 {
		var closedCount atomic.Int64
		worker := NewWorker("race-close", func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
			Host:               "127.0.0.1",
			Port:               broker.port,
			PollTimeoutMs:      10,
			HeartbeatIntervalS: 0.002,
		})
		worker.On("closed", func(...any) { closedCount.Add(1) })
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); worker.Run() }()
		go func() { defer wg.Done(); time.Sleep(time.Millisecond); worker.Close() }()
		go func() { defer wg.Done(); worker.Close() }()
		wg.Wait()
		if closedCount.Load() != 1 {
			t.Fatalf("closed event emitted %d times, want 1", closedCount.Load())
		}
	}
}

func TestAuditRegressionWorkerFailTransientRetryAndCap(t *testing.T) {
	// Verify all 6 transient broker messages are classified retryable and permanent errors are not.
	for _, msg := range []string{
		"PostgreSQL operation queue is saturated",
		"PostgreSQL queue manager is shutting down",
		"Internal server error",
		"Storage unavailable",
		"Rate limit exceeded",
		"Write lock acquisition timed out",
	} {
		if !isTransientTerminalError(&CommandError{Message: msg}) {
			t.Fatalf("expected transient classification for %q", msg)
		}
	}
	for _, msg := range []string{
		"Invalid lock token",
		"Job not found",
		"Not authenticated",
		"Job is not active",
	} {
		if isTransientTerminalError(&CommandError{Message: msg}) {
			t.Fatalf("permanent error %q must not be retried", msg)
		}
	}
	if isTransientTerminalError(&AuthError{Message: "bad token"}) {
		t.Fatal("AuthError must not be retried")
	}
	if !isTransientTerminalError(&ConnectionError{Message: "eof"}) {
		t.Fatal("ConnectionError must be retried")
	}
	if !isTransientTerminalError(&CommandTimeoutError{Message: "timeout"}) {
		t.Fatal("CommandTimeoutError must be retried")
	}

	// Verify FAIL retries up to 5 times (6 total attempts) and stops boundedly.
	oldBackoff := terminalRetryBackoff
	terminalRetryBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { terminalRetryBackoff = oldBackoff }()

	var attempts atomic.Int64
	var delivered atomic.Bool
	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		switch asString(cmd["cmd"]) {
		case "PULLB":
			if delivered.CompareAndSwap(false, true) {
				return map[string]any{
					"ok":     true,
					"jobs":   []any{map[string]any{"id": "cap-1", "name": "x", "data": nil}},
					"tokens": []any{"t1"},
				}, false
			}
			return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
		case "FAIL":
			attempts.Add(1)
			return map[string]any{"ok": false, "error": "Storage unavailable"}, false
		default:
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		}
	})
	var workerErrors atomic.Int64
	worker := NewWorker("fail-cap", func(*Job) (any, error) { return nil, errors.New("err") }, WorkerOptions{
		Host: "127.0.0.1", Port: broker.port, PollTimeoutMs: 20, DisableHeartbeat: true,
	})
	worker.On("error", func(...any) { workerErrors.Add(1) })
	done := make(chan struct{})
	go func() { worker.Run(); close(done) }()
	if !waitUntil(t, 3*time.Second, func() bool { return workerErrors.Load() >= 1 }) {
		worker.Stop()
		<-done
		t.Fatal("exhausted FAIL retry never emitted error")
	}
	worker.Stop()
	<-done
	if attempts.Load() != terminalMaxRetries+1 {
		t.Fatalf("FAIL attempts = %d, want %d (1 initial + %d retries)", attempts.Load(), terminalMaxRetries+1, terminalMaxRetries)
	}
}

func TestAuditRegressionE2EGetJobLogsFormatsEntries(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "logs-e2e")
	job, err := queue.Add("log-task", map[string]any{"step": 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Log("booting", "info"); err != nil {
		t.Fatal(err)
	}
	if err := job.Log("slow io", "warn"); err != nil {
		t.Fatal(err)
	}
	if err := job.Log("failed step", "error"); err != nil {
		t.Fatal(err)
	}

	logs, err := queue.GetJobLogs(job.ID())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"[info] booting", "[warn] slow io", "[error] failed step"}
	if len(logs) != len(want) {
		t.Fatalf("GetJobLogs = %#v, want %#v", logs, want)
	}
	for i := range want {
		if logs[i] != want[i] {
			t.Fatalf("GetJobLogs[%d] = %q, want %q (all=%#v)", i, logs[i], want[i], logs)
		}
	}
}

func TestAuditRegressionE2EWorkerLeaseBoundJobTransitions(t *testing.T) {
	if shared == nil {
		t.Skip("real broker disabled")
	}
	queue := testQueue(t, "worker-lease-transitions")

	var movedToWaitOnce atomic.Bool
	var delayedHandled, waitCompleted, discardedHandled atomic.Bool
	var workerErrors, completedEvents, failedEvents atomic.Int64

	worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		switch job.Name() {
		case "delay-in-proc":
			if err := job.MoveToDelayed(30_000); err != nil {
				return nil, err
			}
			delayedHandled.Store(true)
			return nil, nil
		case "requeue-once":
			if movedToWaitOnce.CompareAndSwap(false, true) {
				if err := job.MoveToWait(); err != nil {
					return nil, err
				}
				return nil, nil
			}
			waitCompleted.Store(true)
			return "finished-second-try", nil
		case "discard-in-proc":
			if err := job.Discard(); err != nil {
				return nil, err
			}
			discardedHandled.Store(true)
			return nil, nil
		default:
			return "ok", nil
		}
	}, WorkerOptions{
		Port:               shared.port,
		Concurrency:        1,
		PollTimeoutMs:      100,
		HeartbeatIntervalS: 0.05,
	})
	worker.On("error", func(args ...any) {
		workerErrors.Add(1)
		t.Logf("unexpected worker error event: %+v", args)
	})
	worker.On("completed", func(...any) { completedEvents.Add(1) })
	worker.On("failed", func(...any) { failedEvents.Add(1) })
	startWorker(t, worker)

	delayedJob, err := queue.Add("delay-in-proc", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	requeueJob, err := queue.Add("requeue-once", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	discardJob, err := queue.Add("discard-in-proc", nil, JobOptions{"attempts": 5})
	if err != nil {
		t.Fatal(err)
	}

	if !waitUntil(t, 15*time.Second, func() bool {
		return delayedHandled.Load() && waitCompleted.Load() && discardedHandled.Load() && completedEvents.Load() == 1
	}) {
		t.Fatalf("transitions did not finish: delayed=%v wait=%v discard=%v completed=%d errors=%d",
			delayedHandled.Load(), waitCompleted.Load(), discardedHandled.Load(), completedEvents.Load(), workerErrors.Load())
	}
	// Give any stray auto-ACK/FAIL time to surface if broken.
	time.Sleep(150 * time.Millisecond)

	if workerErrors.Load() != 0 {
		t.Fatalf("external lease transitions triggered %d worker error events (auto-ACK/FAIL race)", workerErrors.Load())
	}
	if completedEvents.Load() != 1 || failedEvents.Load() != 0 {
		t.Fatalf("events: completed=%d failed=%d, want 1/0", completedEvents.Load(), failedEvents.Load())
	}
	if state, err := queue.GetState(delayedJob.ID()); err != nil || state != "delayed" {
		t.Fatalf("delayed job state = %q (%v), want delayed", state, err)
	}
	if state, err := queue.GetState(requeueJob.ID()); err != nil || state != "completed" {
		t.Fatalf("requeue job state = %q (%v), want completed", state, err)
	}
	if state, err := queue.GetState(discardJob.ID()); err != nil || state != "failed" {
		t.Fatalf("discarded job state = %q (%v), want failed", state, err)
	}
}
