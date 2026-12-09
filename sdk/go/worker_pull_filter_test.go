package bunqueue

import (
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerPullFilterOptionsNormalization(t *testing.T) {
	const wantMaxSafeInt int64 = (1 << 53) - 1

	t.Run("defaults to zero", func(t *testing.T) {
		w := NewWorker("pull-filter-default", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host: "127.0.0.1", Port: 1, DisableHeartbeat: true,
		})
		if w.MinWaitMs() != 0 || w.MinWaiting() != 0 {
			t.Fatalf("defaults = (%d, %d), want (0, 0)", w.MinWaitMs(), w.MinWaiting())
		}
	})

	t.Run("clamps negative values to zero", func(t *testing.T) {
		for _, tc := range []struct {
			minWaitMs  int
			minWaiting int
		}{
			{-1, -1},
			{-500, -42},
			{math.MinInt, math.MinInt},
		} {
			w := NewWorker("pull-filter-neg", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             1,
				MinWaitMs:        tc.minWaitMs,
				MinWaiting:       tc.minWaiting,
				DisableHeartbeat: true,
			})
			if w.MinWaitMs() != 0 || w.MinWaiting() != 0 {
				t.Fatalf("negative (%d, %d) normalized to (%d, %d), want (0, 0)",
					tc.minWaitMs, tc.minWaiting, w.MinWaitMs(), w.MinWaiting())
			}
		}
	})

	t.Run("preserves valid positive values", func(t *testing.T) {
		w := NewWorker("pull-filter-valid", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             1,
			MinWaitMs:        350,
			MinWaiting:       3,
			DisableHeartbeat: true,
		})
		if w.MinWaitMs() != 350 || w.MinWaiting() != 3 {
			t.Fatalf("valid values = (%d, %d), want (350, 3)", w.MinWaitMs(), w.MinWaiting())
		}
	})

	t.Run("clamps above maxSafeInt on 64-bit", func(t *testing.T) {
		if int64(math.MaxInt) <= wantMaxSafeInt {
			t.Skip("32-bit int cannot exceed JS max safe integer")
		}
		exact64 := wantMaxSafeInt
		over64 := wantMaxSafeInt + 1
		exact := int(exact64)
		over := int(over64)

		wExact := NewWorker("pull-filter-exact-max", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             1,
			MinWaitMs:        exact,
			MinWaiting:       exact,
			DisableHeartbeat: true,
		})
		if int64(wExact.MinWaitMs()) != wantMaxSafeInt || int64(wExact.MinWaiting()) != wantMaxSafeInt {
			t.Fatalf("exact maxSafeInt = (%d, %d), want (%d, %d)",
				wExact.MinWaitMs(), wExact.MinWaiting(), wantMaxSafeInt, wantMaxSafeInt)
		}

		for _, input := range []int{over, math.MaxInt} {
			wOver := NewWorker("pull-filter-over-max", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             1,
				MinWaitMs:        input,
				MinWaiting:       input,
				DisableHeartbeat: true,
			})
			if int64(wOver.MinWaitMs()) != wantMaxSafeInt || int64(wOver.MinWaiting()) != wantMaxSafeInt {
				t.Fatalf("overflow input %d clamped to (%d, %d), want (%d, %d)",
					input, wOver.MinWaitMs(), wOver.MinWaiting(), wantMaxSafeInt, wantMaxSafeInt)
			}
		}
	})
}

func TestWorkerPullFilterWireEncoding(t *testing.T) {
	const wantMaxSafeInt int64 = (1 << 53) - 1

	capturePullB := func(t *testing.T, opts WorkerOptions) map[string]any {
		t.Helper()
		var mu sync.Mutex
		var captured map[string]any
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
			if asString(cmd["cmd"]) == "PULLB" {
				mu.Lock()
				if captured == nil {
					captured = cmd
				}
				mu.Unlock()
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		})
		opts.Host = "127.0.0.1"
		opts.Port = broker.port
		opts.PollTimeoutMs = -1 // non-blocking so pollOnce returns promptly
		opts.DisableHeartbeat = true

		w := NewWorker("pull-filter-wire", func(*Job) (any, error) { return nil, nil }, opts)
		defer w.Close()
		if err := w.pollOnce(); err != nil {
			t.Fatalf("pollOnce failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if captured == nil {
			t.Fatal("fake broker did not receive PULLB")
		}
		return captured
	}

	t.Run("omitted when zero", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{})
		if _, ok := cmd["minWaitMs"]; ok {
			t.Fatalf("minWaitMs must be omitted when 0, got %#v", cmd["minWaitMs"])
		}
		if _, ok := cmd["minWaiting"]; ok {
			t.Fatalf("minWaiting must be omitted when 0, got %#v", cmd["minWaiting"])
		}
	})

	t.Run("omitted when negative", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{MinWaitMs: -25, MinWaiting: -3})
		if _, ok := cmd["minWaitMs"]; ok {
			t.Fatalf("minWaitMs must be omitted when negative, got %#v", cmd["minWaitMs"])
		}
		if _, ok := cmd["minWaiting"]; ok {
			t.Fatalf("minWaiting must be omitted when negative, got %#v", cmd["minWaiting"])
		}
	})

	t.Run("sends minWaitMs only", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{MinWaitMs: 350})
		if got, ok := cmd["minWaitMs"]; !ok || asInt(got) != 350 {
			t.Fatalf("minWaitMs = (%#v, %v), want 350", got, ok)
		}
		if _, ok := cmd["minWaiting"]; ok {
			t.Fatalf("minWaiting must be omitted when 0, got %#v", cmd["minWaiting"])
		}
	})

	t.Run("sends minWaiting only", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{MinWaiting: 3})
		if _, ok := cmd["minWaitMs"]; ok {
			t.Fatalf("minWaitMs must be omitted when 0, got %#v", cmd["minWaitMs"])
		}
		if got, ok := cmd["minWaiting"]; !ok || asInt(got) != 3 {
			t.Fatalf("minWaiting = (%#v, %v), want 3", got, ok)
		}
	})

	t.Run("sends both predicates", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{MinWaitMs: 350, MinWaiting: 3})
		if got, ok := cmd["minWaitMs"]; !ok || asInt(got) != 350 {
			t.Fatalf("minWaitMs = (%#v, %v), want 350", got, ok)
		}
		if got, ok := cmd["minWaiting"]; !ok || asInt(got) != 3 {
			t.Fatalf("minWaiting = (%#v, %v), want 3", got, ok)
		}
	})

	t.Run("clamped large predicates travel as jsSafe float64", func(t *testing.T) {
		if int64(math.MaxInt) <= wantMaxSafeInt {
			t.Skip("32-bit int cannot exceed JS max safe integer")
		}
		cmd := capturePullB(t, WorkerOptions{MinWaitMs: math.MaxInt, MinWaiting: math.MaxInt})
		rawWait, ok := cmd["minWaitMs"].(float64)
		if !ok || rawWait != float64(wantMaxSafeInt) {
			t.Fatalf("wire minWaitMs = %T(%#v), want float64(%d)", cmd["minWaitMs"], cmd["minWaitMs"], wantMaxSafeInt)
		}
		rawWaiting, ok := cmd["minWaiting"].(float64)
		if !ok || rawWaiting != float64(wantMaxSafeInt) {
			t.Fatalf("wire minWaiting = %T(%#v), want float64(%d)", cmd["minWaiting"], cmd["minWaiting"], wantMaxSafeInt)
		}
	})
}

func TestWorkerPullFilterMinWaitMsFastWorkerAndFallback(t *testing.T) {
	queue := testQueue(t, "pull-minwait")

	var fastClaimed, fastCompleted atomic.Int64
	var slowClaimed, slowCompleted atomic.Int64
	var slowClaimedAt atomic.Int64

	slowReady := make(chan struct{})
	slow := NewWorker(queue.Name, func(*Job) (any, error) {
		slowClaimedAt.CompareAndSwap(0, time.Now().UnixNano())
		slowClaimed.Add(1)
		return "slow-ok", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    500,
		Concurrency:      1,
		BatchSize:        1,
		MinWaitMs:        350,
		DisableHeartbeat: true,
	})
	slow.On("ready", func(...any) { close(slowReady) })
	slow.On("completed", func(...any) { slowCompleted.Add(1) })
	startWorker(t, slow)
	awaitClosed(t, slowReady, 10*time.Second, "slow worker ready")

	fastReady := make(chan struct{})
	fast := NewWorker(queue.Name, func(*Job) (any, error) {
		fastClaimed.Add(1)
		return "fast-ok", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    500,
		Concurrency:      2,
		MinWaitMs:        0,
		DisableHeartbeat: true,
	})
	fast.On("ready", func(...any) { close(fastReady) })
	fast.On("completed", func(...any) { fastCompleted.Add(1) })
	fastDone := runInBackground(fast)
	t.Cleanup(func() {
		fast.Stop()
		awaitClosed(t, fastDone, 10*time.Second, "fast worker stop")
	})
	awaitClosed(t, fastReady, 10*time.Second, "fast worker ready")

	// Let both workers enter their initial PULLB before enqueuing fresh jobs.
	time.Sleep(50 * time.Millisecond)

	const freshJobs = 5
	for i := range freshJobs {
		if _, err := queue.Add("fresh", map[string]any{"i": i}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if !waitUntil(t, 10*time.Second, func() bool { return fastCompleted.Load() == freshJobs }) {
		t.Fatalf("fast worker completed %d/%d fresh jobs (slow claimed %d)",
			fastCompleted.Load(), freshJobs, slowClaimed.Load())
	}
	if slowClaimed.Load() != 0 {
		t.Fatalf("slow worker (minWaitMs=350) claimed %d fresh jobs while fast worker was active, want 0",
			slowClaimed.Load())
	}

	// Stop the fast worker completely; the slow worker must claim a newly queued job after minWaitMs.
	fast.Close()
	awaitClosed(t, fastDone, 10*time.Second, "fast worker close")

	pushedAt := time.Now()
	if _, err := queue.Add("fallback", map[string]any{"fallback": true}, nil); err != nil {
		t.Fatal(err)
	}
	if !waitUntil(t, 10*time.Second, func() bool { return slowCompleted.Load() == 1 }) {
		t.Fatalf("slow worker never claimed fallback job after fast worker stopped (claimed=%d)", slowClaimed.Load())
	}
	if slowClaimed.Load() != 1 || fastClaimed.Load() != freshJobs {
		t.Fatalf("unexpected counts: fastClaimed=%d slowClaimed=%d, want %d and 1",
			fastClaimed.Load(), slowClaimed.Load(), freshJobs)
	}
	elapsed := time.Unix(0, slowClaimedAt.Load()).Sub(pushedAt)
	if elapsed < 280*time.Millisecond {
		t.Fatalf("slow worker claimed fallback job too early: %v < 280ms (minWaitMs=350)", elapsed)
	}
}

func TestWorkerPullFilterMinWaitingThreshold(t *testing.T) {
	queue := testQueue(t, "pull-minwaiting")

	var claimed, completed atomic.Int64
	ready := make(chan struct{})
	overflow := NewWorker(queue.Name, func(*Job) (any, error) {
		claimed.Add(1)
		return "overflow-ok", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    500,
		Concurrency:      1,
		BatchSize:        1,
		MinWaiting:       3,
		DisableHeartbeat: true,
	})
	overflow.On("ready", func(...any) { close(ready) })
	overflow.On("completed", func(...any) { completed.Add(1) })
	startWorker(t, overflow)
	awaitClosed(t, ready, 10*time.Second, "overflow worker ready")

	time.Sleep(50 * time.Millisecond)

	for i := range 2 {
		if _, err := queue.Add("below-threshold", map[string]any{"i": i}, nil); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(250 * time.Millisecond)
	if claimed.Load() != 0 {
		t.Fatalf("overflow worker (minWaiting=3) claimed %d jobs when only 2 were waiting, want 0", claimed.Load())
	}
	counts, err := queue.GetJobCounts()
	if err != nil {
		t.Fatal(err)
	}
	if counts["waiting"] != 2 {
		t.Fatalf("waiting count = %d, want 2 while below minWaiting threshold", counts["waiting"])
	}

	if _, err := queue.Add("meets-threshold", map[string]any{"i": 2}, nil); err != nil {
		t.Fatal(err)
	}
	if !waitUntil(t, 10*time.Second, func() bool { return completed.Load() >= 1 }) {
		t.Fatalf("overflow worker never claimed once 3rd ready job arrived (claimed=%d)", claimed.Load())
	}

	// With BatchSize=1, claiming 1 job drops ready depth back to 2 (< 3), so the worker stays idle again.
	time.Sleep(200 * time.Millisecond)
	if claimed.Load() != 1 {
		t.Fatalf("overflow worker claimed %d jobs after depth dropped below 3, want 1", claimed.Load())
	}
	counts, err = queue.GetJobCounts()
	if err != nil {
		t.Fatal(err)
	}
	if counts["waiting"] != 2 {
		t.Fatalf("remaining waiting count = %d, want 2 after single overflow claim", counts["waiting"])
	}
}

func TestWorkerPullFilterMaxSafeIntAcceptedByBroker(t *testing.T) {
	queue := testQueue(t, "pull-maxsafe")
	w := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    -1,
		MinWaitMs:        math.MaxInt,
		MinWaiting:       math.MaxInt,
		DisableHeartbeat: true,
	})
	defer w.Close()

	if err := w.pollOnce(); err != nil {
		t.Fatalf("broker rejected clamped maxSafeInt pull predicates: %v", err)
	}
}
