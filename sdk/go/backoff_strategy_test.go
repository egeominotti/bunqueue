package bunqueue

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBackoffOptionsValidationAndWireEncoding(t *testing.T) {
	t.Run("BackoffOptions struct and pointer encode cleanly", func(t *testing.T) {
		opts := BackoffOptions{
			Type:     "exponential",
			Delay:    intPtr(250),
			MaxDelay: intPtr(5000),
			Jitter:   float64Ptr(0.5),
		}
		wire, err := optionsToWire(JobOptions{"backoff": opts})
		if err != nil {
			t.Fatalf("optionsToWire(BackoffOptions) failed: %v", err)
		}
		b, ok := wire["backoff"].(map[string]any)
		if !ok {
			t.Fatalf("expected wire backoff map, got %T", wire["backoff"])
		}
		if b["type"] != "exponential" || b["delay"] != int64(250) || b["maxDelay"] != int64(5000) || b["jitter"] != 0.5 {
			t.Fatalf("unexpected wire backoff: %#v", b)
		}

		wirePtr, err := optionsToWire(JobOptions{"backoff": &BackoffOptions{Type: "custom-only"}})
		if err != nil {
			t.Fatalf("optionsToWire(*BackoffOptions) failed: %v", err)
		}
		bPtr := wirePtr["backoff"].(map[string]any)
		if bPtr["type"] != "custom-only" || len(bPtr) != 1 {
			t.Fatalf("expected only type key, got %#v", bPtr)
		}

		var nilPtr *BackoffOptions
		wireNil, err := optionsToWire(JobOptions{"backoff": nilPtr})
		if err != nil {
			t.Fatalf("optionsToWire(nil *BackoffOptions) failed: %v", err)
		}
		if _, present := wireNil["backoff"]; present {
			t.Fatalf("expected nil *BackoffOptions to be omitted, got %#v", wireNil)
		}
	})

	t.Run("jsSafe supports BackoffOptions and *BackoffOptions", func(t *testing.T) {
		bigDelay := int(math.MaxInt32) + 5
		if int64(bigDelay) <= math.MaxInt32 {
			bigDelay = 100
		}
		negZero := math.Copysign(0, -1)
		safeVal, err := jsSafe(BackoffOptions{
			Type:   "custom",
			Delay:  &bigDelay,
			Jitter: &negZero,
		})
		if err != nil {
			t.Fatalf("jsSafe(BackoffOptions) failed: %v", err)
		}
		m, ok := safeVal.(map[string]any)
		if !ok {
			t.Fatalf("expected map from jsSafe(BackoffOptions), got %T", safeVal)
		}
		if m["type"] != "custom" {
			t.Fatalf("unexpected type: %v", m["type"])
		}
		if j, ok := m["jitter"].(float64); !ok || j != 0 || math.Signbit(j) {
			t.Fatalf("expected normalized +0.0 jitter, got %v (signbit=%v)", m["jitter"], math.Signbit(j))
		}
		if int64(bigDelay) > math.MaxInt32 {
			if _, ok := m["delay"].(float64); !ok {
				t.Fatalf("expected >int32 delay converted to float64, got %T", m["delay"])
			}
		}

		var nilPtr *BackoffOptions
		nilOut, err := jsSafe(nilPtr)
		if err != nil || nilOut != nil {
			t.Fatalf("expected (nil, nil) for nil *BackoffOptions, got (%v, %v)", nilOut, err)
		}

		if _, err := jsSafe(&BackoffOptions{Type: "fixed", Jitter: float64Ptr(1.5)}); err == nil {
			t.Fatal("expected jsSafe to reject invalid *BackoffOptions jitter")
		}
	})

	t.Run("valid jitter values in maps and scheduler opts", func(t *testing.T) {
		validJitters := []any{0, 0.0, math.Copysign(0, -1), 0.25, 0.5, 1, 1.0, float32(0.5), int64(0), uint8(1), json.Number("0.75"), nil}
		for _, j := range validJitters {
			orig := map[string]any{"type": "fixed", "delay": 100, "jitter": j}
			wire, err := optionsToWire(JobOptions{"backoff": orig})
			if err != nil {
				t.Fatalf("expected jitter %#v (%T) to pass optionsToWire, got %v", j, j, err)
			}
			if _, ok := wire["backoff"].(map[string]any); !ok {
				t.Fatalf("expected backoff map for jitter %#v", j)
			}

			cmd := map[string]any{}
			if err := applySchedulerJobOpts(cmd, JobOptions{"backoff": orig}); err != nil {
				t.Fatalf("expected jitter %#v (%T) to pass applySchedulerJobOpts, got %v", j, j, err)
			}
		}

		// Numeric backoff still passes through unchanged.
		wire, err := optionsToWire(JobOptions{"backoff": 1500})
		if err != nil || wire["backoff"] != 1500 {
			t.Fatalf("expected numeric backoff 1500 passthrough, got (%v, %v)", wire["backoff"], err)
		}
	})

	t.Run("invalid jitter rejected before wire I/O", func(t *testing.T) {
		invalidValues := []any{
			math.NaN(),
			math.Inf(1),
			math.Inf(-1),
			-0.001,
			-1,
			1.001,
			2,
			uint64(2),
			"0.5",
			true,
			[]any{0.5},
			json.Number("bad"),
		}
		// Unreachable port: validation must reject locally before dialing.
		deadQueue := NewQueue("dead-backoff-test", Options{Host: "127.0.0.1", Port: 1, ConnectTimeout: 200 * time.Millisecond})
		defer deadQueue.Close()
		deadFlow := NewFlowProducer(Options{Host: "127.0.0.1", Port: 1, ConnectTimeout: 200 * time.Millisecond})
		defer deadFlow.Close()

		for _, bad := range invalidValues {
			badOpts := JobOptions{"backoff": map[string]any{"type": "fixed", "delay": 100, "jitter": bad}}
			if _, err := optionsToWire(badOpts); err == nil {
				t.Fatalf("optionsToWire accepted invalid jitter %#v (%T)", bad, bad)
			}
			if err := applySchedulerJobOpts(map[string]any{}, badOpts); err == nil {
				t.Fatalf("applySchedulerJobOpts accepted invalid jitter %#v (%T)", bad, bad)
			}
			if _, err := deadQueue.Add("job", nil, badOpts); err == nil || !strings.Contains(err.Error(), "jitter") {
				t.Fatalf("Queue.Add must reject invalid jitter %#v before I/O, got: %v", bad, err)
			}
			if _, err := deadQueue.AddBulk([]BulkEntry{{Name: "job", Opts: badOpts}}); err == nil || !strings.Contains(err.Error(), "jitter") {
				t.Fatalf("Queue.AddBulk must reject invalid jitter %#v before I/O, got: %v", bad, err)
			}
			if err := deadQueue.UpsertJobScheduler("sched", SchedulerRepeat{EveryMs: 1000}, SchedulerTemplate{Name: "job", Opts: badOpts}); err == nil || !strings.Contains(err.Error(), "jitter") {
				t.Fatalf("UpsertJobScheduler must reject invalid jitter %#v before I/O, got: %v", bad, err)
			}
			if _, err := deadFlow.Add(FlowJob{Name: "root", QueueName: "q", Opts: badOpts}); err == nil || !strings.Contains(err.Error(), "jitter") {
				t.Fatalf("FlowProducer.Add must reject invalid jitter %#v before I/O, got: %v", bad, err)
			}
		}

		for _, badFloat := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -0.1, 1.1} {
			if _, err := optionsToWire(JobOptions{"backoff": BackoffOptions{Type: "fixed", Jitter: float64Ptr(badFloat)}}); err == nil {
				t.Fatalf("BackoffOptions accepted invalid jitter %v", badFloat)
			}
			if _, err := optionsToWire(JobOptions{"backoff": &BackoffOptions{Type: "fixed", Jitter: float64Ptr(badFloat)}}); err == nil {
				t.Fatalf("*BackoffOptions accepted invalid jitter %v", badFloat)
			}
		}
	})
}

func TestEvalBackoffStrategyUnit(t *testing.T) {
	job := newJob(map[string]any{"id": "j1"}, nil, "")
	baseErr := errors.New("boom")

	if delay, err := evalBackoffStrategy(func(int, string, error, *Job) int { return 250 }, 1, "custom", baseErr, job); err != nil || delay != 250 {
		t.Fatalf("expected (250, nil), got (%d, %v)", delay, err)
	}
	if delay, err := evalBackoffStrategy(func(int, string, error, *Job) int { return 0 }, 1, "custom", baseErr, job); err != nil || delay != 0 {
		t.Fatalf("expected (0, nil), got (%d, %v)", delay, err)
	}
	if delay, err := evalBackoffStrategy(func(int, string, error, *Job) int { return -1 }, 1, "custom", baseErr, job); err != nil || delay != -1 {
		t.Fatalf("expected (-1, nil), got (%d, %v)", delay, err)
	}
	if _, err := evalBackoffStrategy(func(int, string, error, *Job) int { return -2 }, 1, "custom", baseErr, job); err == nil {
		t.Fatal("expected error for delay < -1")
	}
	panicCause := errors.New("strategy-crash")
	if _, err := evalBackoffStrategy(func(int, string, error, *Job) int { panic(panicCause) }, 1, "custom", baseErr, job); !errors.Is(err, panicCause) {
		t.Fatalf("expected wrapped panic error, got %v", err)
	}
	if _, err := evalBackoffStrategy(func(int, string, error, *Job) int { panic("string-panic") }, 1, "custom", baseErr, job); err == nil || !strings.Contains(err.Error(), "string-panic") {
		t.Fatalf("expected panic error containing message, got %v", err)
	}

	if typ, ok := customBackoffType(map[string]any{"backoffConfig": map[string]any{"type": "custom-x"}}); !ok || typ != "custom-x" {
		t.Fatalf("expected (custom-x, true), got (%q, %v)", typ, ok)
	}
	for _, raw := range []map[string]any{
		nil,
		{},
		{"backoffConfig": nil},
		{"backoffConfig": "bad"},
		{"backoffConfig": map[string]any{"type": ""}},
		{"backoffConfig": map[string]any{"type": "fixed"}},
		{"backoffConfig": map[string]any{"type": "exponential"}},
	} {
		if typ, ok := customBackoffType(raw); ok {
			t.Fatalf("expected bypass for %#v, got %q", raw, typ)
		}
	}
	if got := asIntDefault(nil, 3); got != 3 {
		t.Fatalf("asIntDefault(nil, 3) = %d, want 3", got)
	}
	if got := asIntDefault(int64(5), 3); got != 5 {
		t.Fatalf("asIntDefault(5, 3) = %d, want 5", got)
	}
	if got := asIntDefault(0, 3); got != 0 {
		t.Fatalf("asIntDefault(0, 3) = %d, want 0", got)
	}
}

func TestBackoffJitterLiveBroker(t *testing.T) {
	queue := testQueue(t, "backoff-jitter")
	job, err := queue.Add("fixed-j0", map[string]any{"n": 1}, JobOptions{
		"attempts": 2,
		"backoff": BackoffOptions{
			Type:   "fixed",
			Delay:  intPtr(200),
			Jitter: float64Ptr(0),
		},
	})
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}
	fetched, err := queue.GetJob(job.ID())
	if err != nil || fetched == nil {
		t.Fatalf("GetJob failed: %v", err)
	}
	cfg := asMap(fetched.Raw["backoffConfig"])
	if asString(cfg["type"]) != "fixed" || asInt(cfg["delay"]) != 200 || cfg["jitter"] == nil {
		t.Fatalf("unexpected persisted backoffConfig: %#v", cfg)
	}

	var attempts atomic.Int32
	var completed atomic.Bool
	worker := NewWorker(queue.Name, func(j *Job) (any, error) {
		if attempts.Add(1) == 1 {
			return nil, errors.New("transient")
		}
		return "fixed-ok", nil
	}, WorkerOptions{Port: shared.port, Concurrency: 1, PollTimeoutMs: 200})
	worker.On("completed", func(...any) { completed.Store(true) })

	start := time.Now()
	startWorker(t, worker)
	if !waitUntil(t, 10*time.Second, completed.Load) {
		t.Fatal("job did not complete")
	}
	if elapsed := time.Since(start); elapsed < 170*time.Millisecond {
		t.Fatalf("fixed jitter=0 delay=200 retried too fast: %v", elapsed)
	}
}

func TestWorkerBackoffStrategyPositiveAndZeroAndAbort(t *testing.T) {
	t.Run("positive delay", func(t *testing.T) {
		queue := testQueue(t, "backoff-pos")
		if _, err := queue.Add("lin", nil, JobOptions{
			"attempts": 3,
			"backoff":  BackoffOptions{Type: "custom-linear"},
		}); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
		var mu sync.Mutex
		var seenAttempts []int
		var seenTypes []string
		var runCount atomic.Int32
		var completed atomic.Bool

		worker := NewWorker(queue.Name, func(j *Job) (any, error) {
			if runCount.Add(1) < 3 {
				return nil, errors.New("retry-me")
			}
			return "done", nil
		}, WorkerOptions{
			Port:          shared.port,
			Concurrency:   1,
			PollTimeoutMs: 200,
			BackoffStrategy: func(attemptsMade int, backoffType string, err error, job *Job) int {
				mu.Lock()
				seenAttempts = append(seenAttempts, attemptsMade)
				seenTypes = append(seenTypes, backoffType)
				mu.Unlock()
				if err == nil || job == nil || job.ID() == "" {
					t.Errorf("expected non-nil err and job in strategy")
				}
				return attemptsMade * 150
			},
		})
		worker.On("completed", func(...any) { completed.Store(true) })

		start := time.Now()
		startWorker(t, worker)
		if !waitUntil(t, 10*time.Second, completed.Load) {
			t.Fatal("positive-delay job did not complete")
		}
		if elapsed := time.Since(start); elapsed < 380*time.Millisecond {
			t.Fatalf("expected >=380ms total retry delay (150+300), got %v", elapsed)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seenAttempts) != 2 || seenAttempts[0] != 1 || seenAttempts[1] != 2 {
			t.Fatalf("unexpected strategy attemptsMade sequence: %v", seenAttempts)
		}
		if seenTypes[0] != "custom-linear" || seenTypes[1] != "custom-linear" {
			t.Fatalf("unexpected strategy types: %v", seenTypes)
		}
	})

	t.Run("zero delay overrides large default backoff", func(t *testing.T) {
		queue := testQueue(t, "backoff-zero")
		if _, err := queue.Add("zero", nil, JobOptions{
			"attempts": 3,
			"backoff":  BackoffOptions{Type: "custom-zero", Delay: intPtr(60_000)},
		}); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
		var runCount atomic.Int32
		var completed atomic.Bool
		worker := NewWorker(queue.Name, func(j *Job) (any, error) {
			if runCount.Add(1) == 1 {
				return nil, errors.New("fail-once")
			}
			return "zero-ok", nil
		}, WorkerOptions{
			Port:          shared.port,
			Concurrency:   1,
			PollTimeoutMs: 200,
			BackoffStrategy: func(int, string, error, *Job) int {
				return 0
			},
		})
		worker.On("completed", func(...any) { completed.Store(true) })
		start := time.Now()
		startWorker(t, worker)
		if !waitUntil(t, 5*time.Second, completed.Load) {
			t.Fatal("zero-delay job did not retry promptly")
		}
		if elapsed := time.Since(start); elapsed >= 5*time.Second {
			t.Fatalf("zero-delay retry took too long: %v", elapsed)
		}
	})

	t.Run("abort (-1) skips remaining retries immediately", func(t *testing.T) {
		queue := testQueue(t, "backoff-abort")
		job, err := queue.Add("abort", nil, JobOptions{
			"attempts": 5,
			"backoff":  BackoffOptions{Type: "custom-abort"},
		})
		if err != nil {
			t.Fatalf("Add failed: %v", err)
		}
		var runCount atomic.Int32
		var failed atomic.Bool
		worker := NewWorker(queue.Name, func(j *Job) (any, error) {
			runCount.Add(1)
			return nil, errors.New("abort-me")
		}, WorkerOptions{
			Port:          shared.port,
			Concurrency:   1,
			PollTimeoutMs: 200,
			BackoffStrategy: func(int, string, error, *Job) int {
				return -1
			},
		})
		worker.On("failed", func(...any) { failed.Store(true) })
		startWorker(t, worker)
		if !waitUntil(t, 10*time.Second, func() bool {
			state, err := queue.GetState(job.ID())
			return err == nil && state == "failed"
		}) {
			t.Fatal("aborted job did not move to failed state")
		}
		if !failed.Load() || runCount.Load() != 1 {
			t.Fatalf("expected exactly 1 run and failed event, got runs=%d failed=%v", runCount.Load(), failed.Load())
		}
		snap, err := queue.GetJob(job.ID())
		if err != nil || snap == nil || snap.AttemptsMade() != 1 {
			t.Fatalf("expected attempts=1 after abort, got snap=%#v err=%v", snap, err)
		}
	})
}

func TestWorkerBackoffStrategyFallbacksAndBypass(t *testing.T) {
	t.Run("panic and invalid (< -1) emit error and fall back to broker backoff", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			strategy BackoffStrategy
		}{
			{
				name:     "panic",
				strategy: func(int, string, error, *Job) int { panic("strategy exploded") },
			},
			{
				name:     "invalid-negative",
				strategy: func(int, string, error, *Job) int { return -5 },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				queue := testQueue(t, "backoff-"+tc.name)
				if _, err := queue.Add("job", nil, JobOptions{
					"attempts": 2,
					"backoff":  BackoffOptions{Type: "custom-" + tc.name, Delay: intPtr(50), Jitter: float64Ptr(0)},
				}); err != nil {
					t.Fatalf("Add failed: %v", err)
				}
				var runCount atomic.Int32
				var completed atomic.Bool
				var errorCount atomic.Int32
				worker := NewWorker(queue.Name, func(j *Job) (any, error) {
					if runCount.Add(1) == 1 {
						return nil, errors.New("transient")
					}
					return "recovered", nil
				}, WorkerOptions{
					Port:            shared.port,
					Concurrency:     1,
					PollTimeoutMs:   200,
					BackoffStrategy: tc.strategy,
				})
				worker.On("error", func(...any) { errorCount.Add(1) })
				worker.On("completed", func(...any) { completed.Store(true) })
				startWorker(t, worker)
				if !waitUntil(t, 10*time.Second, completed.Load) {
					t.Fatalf("%s fallback job did not complete", tc.name)
				}
				if errorCount.Load() < 1 {
					t.Fatalf("%s expected worker error event to be emitted", tc.name)
				}
			})
		}
	})

	t.Run("built-in backoff types, final attempt, and UnrecoverableError bypass strategy", func(t *testing.T) {
		queue := testQueue(t, "backoff-bypass")
		cases := []JobOptions{
			{"attempts": 2, "backoff": BackoffOptions{Type: "fixed", Delay: intPtr(30), Jitter: float64Ptr(0)}},
			{"attempts": 2, "backoff": BackoffOptions{Type: "exponential", Delay: intPtr(30), Jitter: float64Ptr(0)}},
			{"attempts": 2, "backoff": 30},
			{"attempts": 1, "backoff": BackoffOptions{Type: "custom-final"}},
			{"attempts": 3, "backoff": BackoffOptions{Type: "custom-unrec"}},
		}
		for i, opts := range cases {
			name := "retry-once"
			if i == 3 {
				name = "final-only"
			} else if i == 4 {
				name = "unrec"
			}
			if _, err := queue.Add(name, nil, opts); err != nil {
				t.Fatalf("Add case %d failed: %v", i, err)
			}
		}

		var mu sync.Mutex
		seen := map[string]bool{}
		var strategyCalls atomic.Int32
		var completed atomic.Int32
		var failed atomic.Int32

		worker := NewWorker(queue.Name, func(j *Job) (any, error) {
			if j.Name() == "unrec" {
				return nil, NewUnrecoverableError("stop")
			}
			if j.Name() == "final-only" {
				return nil, errors.New("last-attempt")
			}
			mu.Lock()
			first := !seen[j.ID()]
			seen[j.ID()] = true
			mu.Unlock()
			if first {
				return nil, errors.New("fail-once")
			}
			return "ok", nil
		}, WorkerOptions{
			Port:          shared.port,
			Concurrency:   2,
			PollTimeoutMs: 200,
			BackoffStrategy: func(int, string, error, *Job) int {
				strategyCalls.Add(1)
				return 100
			},
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		worker.On("failed", func(...any) { failed.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 10*time.Second, func() bool {
			return completed.Load() >= 3 && failed.Load() >= 2
		}) {
			t.Fatalf("bypass jobs did not finish: completed=%d failed=%d", completed.Load(), failed.Load())
		}
		if calls := strategyCalls.Load(); calls != 0 {
			t.Fatalf("expected BackoffStrategy to be bypassed (0 calls), got %d", calls)
		}
	})
}
