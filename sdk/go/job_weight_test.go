package bunqueue

import (
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestJobWeightOptionsToWire(t *testing.T) {
	t.Run("omitted when unset or nil", func(t *testing.T) {
		for name, opts := range map[string]JobOptions{
			"nil opts":   nil,
			"empty opts": {},
			"nil weight": {"weight": nil},
		} {
			wire, err := optionsToWire(opts)
			if err != nil {
				t.Fatalf("%s: unexpected error: %v", name, err)
			}
			if _, present := wire["weight"]; present {
				t.Fatalf("%s: weight must be omitted, got %#v", name, wire["weight"])
			}
		}
	})

	t.Run("omitted when equal to one", func(t *testing.T) {
		ones := []any{
			int(1), int8(1), int16(1), int32(1), int64(1),
			uint(1), uint8(1), uint16(1), uint32(1), uint64(1),
			float32(1), float64(1),
		}
		for _, v := range ones {
			wire, err := optionsToWire(JobOptions{"weight": v})
			if err != nil {
				t.Fatalf("weight %T(%v): unexpected error: %v", v, v, err)
			}
			if _, present := wire["weight"]; present {
				t.Fatalf("weight %T(%v) must be omitted on wire, got %#v", v, v, wire["weight"])
			}
		}
	})

	t.Run("includes valid weights above one", func(t *testing.T) {
		cases := []struct {
			input any
			want  int64
		}{
			{int(2), 2},
			{int8(12), 12},
			{int16(500), 500},
			{int32(50_000), 50_000},
			{int64(5_000_000_000), 5_000_000_000},
			{int64(maxSafeInt), maxSafeInt},
			{uint(42), 42},
			{uint8(8), 8},
			{uint16(1000), 1000},
			{uint32(70_000), 70_000},
			{uint64(maxSafeInt), maxSafeInt},
			{float32(64), 64},
			{float64(500), 500},
			{float64(maxSafeInt), maxSafeInt},
		}
		for _, tc := range cases {
			wire, err := optionsToWire(JobOptions{"weight": tc.input})
			if err != nil {
				t.Fatalf("weight %T(%v): unexpected error: %v", tc.input, tc.input, err)
			}
			got, ok := wire["weight"].(int64)
			if !ok || got != tc.want {
				t.Fatalf("weight %T(%v) -> %T(%#v), want int64(%d)", tc.input, tc.input, wire["weight"], wire["weight"], tc.want)
			}
		}
	})

	t.Run("rejects invalid weights with error mentioning weight", func(t *testing.T) {
		invalid := []any{
			int(0), int8(0), int16(0), int32(0), int64(0),
			uint(0), uint8(0), uint16(0), uint32(0), uint64(0),
			float32(0), float64(0),
			int(-1), int8(-1), int16(-5), int32(-10), int64(-100), int64(math.MinInt64),
			float32(-2), float64(-1),
			int64(maxSafeInt + 1), int64(math.MaxInt64),
			uint64(maxSafeInt + 1), uint64(math.MaxUint64),
			float64(maxSafeInt + 1), float32(maxSafeInt), // float32 rounds 2^53-1 up to 2^53
			0.5, 1.5, float32(2.5),
			math.NaN(), math.Inf(1), math.Inf(-1),
			float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1)),
			"10", "1", true, false, []int{5}, map[string]any{"w": 5},
		}
		if int64(math.MaxInt) > maxSafeInt {
			over := maxSafeInt + 1
			invalid = append(invalid, int(over), uint(over))
		}
		for _, val := range invalid {
			_, err := optionsToWire(JobOptions{"weight": val})
			if err == nil {
				t.Fatalf("invalid weight %T(%#v) was accepted", val, val)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "weight") {
				t.Fatalf("invalid weight %T(%#v) error %q does not mention weight", val, val, err.Error())
			}
		}
	})
}

func TestJobWeightAccessor(t *testing.T) {
	var nilJob *Job
	if got := nilJob.Weight(); got != 1 {
		t.Fatalf("nil job Weight() = %d, want 1", got)
	}

	cases := []struct {
		name string
		raw  map[string]any
		want int64
	}{
		{"missing", map[string]any{}, 1},
		{"nil", map[string]any{"weight": nil}, 1},
		{"one", map[string]any{"weight": int64(1)}, 1},
		{"int", map[string]any{"weight": int(750)}, 750},
		{"int64", map[string]any{"weight": int64(5_000_000_000)}, 5_000_000_000},
		{"uint64", map[string]any{"weight": uint64(maxSafeInt)}, maxSafeInt},
		{"float64", map[string]any{"weight": float64(maxSafeInt)}, maxSafeInt},
		{"float32", map[string]any{"weight": float32(128)}, 128},
		{"zero falls back to 1", map[string]any{"weight": int64(0)}, 1},
		{"negative falls back to 1", map[string]any{"weight": int64(-3)}, 1},
		{"fractional falls back to 1", map[string]any{"weight": 1.5}, 1},
		{"nan falls back to 1", map[string]any{"weight": math.NaN()}, 1},
		{"inf falls back to 1", map[string]any{"weight": math.Inf(1)}, 1},
		{"unsafe int64 falls back to 1", map[string]any{"weight": int64(maxSafeInt + 1)}, 1},
		{"string falls back to 1", map[string]any{"weight": "500"}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := newJob(tc.raw, nil, "")
			if got := job.Weight(); got != tc.want {
				t.Fatalf("Weight() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestJobWeightWireEncodingAndZeroIOValidation(t *testing.T) {
	var mu sync.Mutex
	var cmds []map[string]any
	var nextID atomic.Int64

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		mu.Lock()
		cmds = append(cmds, cmd)
		mu.Unlock()
		switch asString(cmd["cmd"]) {
		case "PUSH":
			return map[string]any{"ok": true, "id": fmt.Sprintf("j-%d", nextID.Add(1))}, false
		case "PUSHB":
			jobs := asSlice(cmd["jobs"])
			ids := make([]any, len(jobs))
			for i := range jobs {
				ids[i] = fmt.Sprintf("b-%d", nextID.Add(1))
			}
			return map[string]any{"ok": true, "ids": ids}, false
		default:
			return map[string]any{"ok": true}, false
		}
	})

	queue := NewQueue("weight-wire", Options{Host: "127.0.0.1", Port: broker.port})
	defer queue.Close()

	resetCaptured := func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		out := cmds
		cmds = nil
		return out
	}

	t.Run("PUSH omits default and 1, sends weight > 1 with jsSafe", func(t *testing.T) {
		jDefault, err := queue.Add("a", map[string]any{"k": 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if jDefault.Weight() != 1 {
			t.Fatalf("default job Weight() = %d, want 1", jDefault.Weight())
		}

		jOne, err := queue.Add("b", map[string]any{"k": 2}, JobOptions{"weight": 1})
		if err != nil {
			t.Fatal(err)
		}
		if jOne.Weight() != 1 {
			t.Fatalf("weight=1 job Weight() = %d, want 1", jOne.Weight())
		}

		jWeighted, err := queue.Add("c", map[string]any{"k": 3}, JobOptions{"weight": 500})
		if err != nil {
			t.Fatal(err)
		}
		if jWeighted.Weight() != 500 {
			t.Fatalf("weight=500 job Weight() = %d, want 500", jWeighted.Weight())
		}

		jLarge, err := queue.Add("d", map[string]any{"k": 4}, JobOptions{"weight": maxSafeInt})
		if err != nil {
			t.Fatal(err)
		}
		if jLarge.Weight() != maxSafeInt {
			t.Fatalf("weight=maxSafeInt job Weight() = %d, want %d", jLarge.Weight(), maxSafeInt)
		}

		captured := resetCaptured()
		if len(captured) != 4 {
			t.Fatalf("captured %d commands, want 4", len(captured))
		}
		if _, present := captured[0]["weight"]; present {
			t.Fatalf("default PUSH must omit weight, got %#v", captured[0]["weight"])
		}
		if _, present := captured[1]["weight"]; present {
			t.Fatalf("weight=1 PUSH must omit weight, got %#v", captured[1]["weight"])
		}
		if got := asInt(captured[2]["weight"]); got != 500 {
			t.Fatalf("weight=500 PUSH sent %#v, want 500", captured[2]["weight"])
		}
		rawLarge, ok := captured[3]["weight"].(float64)
		if !ok || rawLarge != float64(maxSafeInt) {
			t.Fatalf("maxSafeInt PUSH must travel as jsSafe float64, got %T(%#v)", captured[3]["weight"], captured[3]["weight"])
		}
	})

	t.Run("PUSH rejects invalid weight before any I/O", func(t *testing.T) {
		resetCaptured()
		for _, bad := range []any{0, -1, int64(maxSafeInt + 1), 1.5, "10"} {
			if _, err := queue.Add("bad", nil, JobOptions{"weight": bad}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "weight") {
				t.Fatalf("Add with weight=%#v: err = %v, want error mentioning weight", bad, err)
			}
		}
		if captured := resetCaptured(); len(captured) != 0 {
			t.Fatalf("invalid Add performed %d broker calls, want 0", len(captured))
		}
	})

	t.Run("PUSHB omits 1 and includes > 1, rejects invalid before I/O", func(t *testing.T) {
		resetCaptured()
		ids, err := queue.AddBulk([]BulkEntry{
			{Name: "e0", Data: 1},
			{Name: "e1", Data: 2, Opts: JobOptions{"weight": 1}},
			{Name: "e2", Data: 3, Opts: JobOptions{"weight": 250}},
			{Name: "e3", Data: 4, Opts: JobOptions{"weight": int64(5_000_000_000)}},
		})
		if err != nil || len(ids) != 4 {
			t.Fatalf("AddBulk failed: ids=%v err=%v", ids, err)
		}
		captured := resetCaptured()
		if len(captured) != 1 {
			t.Fatalf("captured %d commands, want 1", len(captured))
		}
		jobs := asSlice(captured[0]["jobs"])
		if len(jobs) != 4 {
			t.Fatalf("PUSHB jobs len = %d, want 4", len(jobs))
		}
		if _, present := asMap(jobs[0])["weight"]; present {
			t.Fatalf("PUSHB entry 0 must omit weight, got %#v", asMap(jobs[0])["weight"])
		}
		if _, present := asMap(jobs[1])["weight"]; present {
			t.Fatalf("PUSHB entry 1 (weight=1) must omit weight, got %#v", asMap(jobs[1])["weight"])
		}
		if got := asInt(asMap(jobs[2])["weight"]); got != 250 {
			t.Fatalf("PUSHB entry 2 weight = %#v, want 250", asMap(jobs[2])["weight"])
		}
		if raw, ok := asMap(jobs[3])["weight"].(float64); !ok || raw != 5_000_000_000 {
			t.Fatalf("PUSHB entry 3 weight = %T(%#v), want float64(5000000000)", asMap(jobs[3])["weight"], asMap(jobs[3])["weight"])
		}

		// Invalid entry in AddBulk must reject before sending PUSHB.
		_, err = queue.AddBulk([]BulkEntry{
			{Name: "ok", Data: 1, Opts: JobOptions{"weight": 10}},
			{Name: "bad", Data: 2, Opts: JobOptions{"weight": 0}},
		})
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "weight") {
			t.Fatalf("AddBulk with invalid weight: err = %v, want error mentioning weight", err)
		}
		if captured := resetCaptured(); len(captured) != 0 {
			t.Fatalf("invalid AddBulk performed %d broker calls, want 0", len(captured))
		}
	})

	t.Run("FlowProducer omits 1, includes > 1, rejects invalid before I/O", func(t *testing.T) {
		var flowCmd map[string]any
		calls := 0
		producer := &FlowProducer{Connection: NewConnection(Options{})}
		producer.call = func(command map[string]any) (map[string]any, error) {
			calls++
			flowCmd = command
			rawJobs := command["jobs"].([]map[string]any)
			snapshots := make([]any, 0, len(rawJobs))
			for _, item := range rawJobs {
				snap := map[string]any{"id": item["id"], "queue": item["queue"]}
				for k, v := range asMap(item["input"]) {
					snap[k] = v
				}
				snapshots = append(snapshots, snap)
			}
			return map[string]any{"data": map[string]any{"jobs": snapshots}}, nil
		}

		if _, err := producer.Add(FlowJob{
			Name: "bad-flow", QueueName: "q", Opts: JobOptions{"weight": -5},
		}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "weight") {
			t.Fatalf("FlowProducer with invalid weight: err = %v, want error mentioning weight", err)
		}
		if calls != 0 {
			t.Fatalf("invalid FlowProducer performed %d calls, want 0", calls)
		}

		tree, err := producer.Add(FlowJob{
			Name:      "parent",
			QueueName: "q",
			Opts:      JobOptions{"weight": 300},
			Children: []FlowJob{{
				Name:      "child",
				QueueName: "q",
				Opts:      JobOptions{"weight": 1},
			}},
		})
		if err != nil {
			t.Fatalf("FlowProducer valid weight failed: %v", err)
		}
		if tree.Job.Weight() != 300 {
			t.Fatalf("parent flow job Weight() = %d, want 300", tree.Job.Weight())
		}
		if tree.Children[0].Job.Weight() != 1 {
			t.Fatalf("child flow job Weight() = %d, want 1", tree.Children[0].Job.Weight())
		}
		planned := flowCmd["jobs"].([]map[string]any)
		if _, present := asMap(planned[0]["input"])["weight"]; present {
			t.Fatalf("child weight=1 must be omitted from PUSHF, got %#v", asMap(planned[0]["input"])["weight"])
		}
		if got, ok := asMap(planned[1]["input"])["weight"].(int64); !ok || got != 300 {
			t.Fatalf("parent weight=300 in PUSHF = %T(%#v), want int64(300)", asMap(planned[1]["input"])["weight"], asMap(planned[1]["input"])["weight"])
		}
	})
}

func TestJobWeightRoundtripAndRateLimitE2E(t *testing.T) {
	if shared == nil {
		t.Skip("requires live broker (BUNQUEUE_TEST_UNIT_ONLY=1)")
	}

	t.Run("Add, AddBulk, GetJob, and Worker PULLB preserve weight", func(t *testing.T) {
		queue := testQueue(t, "weight-rt")

		jDef, err := queue.Add("def", map[string]any{"n": 0}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jOne, err := queue.Add("one", map[string]any{"n": 1}, JobOptions{"weight": 1})
		if err != nil {
			t.Fatal(err)
		}
		jMed, err := queue.Add("med", map[string]any{"n": 2}, JobOptions{"weight": 400})
		if err != nil {
			t.Fatal(err)
		}
		jBig, err := queue.Add("big", map[string]any{"n": 3}, JobOptions{"weight": int64(5_000_000_000)})
		if err != nil {
			t.Fatal(err)
		}
		jMax, err := queue.Add("max", map[string]any{"n": 4}, JobOptions{"weight": maxSafeInt})
		if err != nil {
			t.Fatal(err)
		}

		bulkIDs, err := queue.AddBulk([]BulkEntry{
			{Name: "b1", Data: map[string]any{"n": 5}, Opts: JobOptions{"weight": 1}},
			{Name: "b2", Data: map[string]any{"n": 6}, Opts: JobOptions{"weight": 250}},
		})
		if err != nil || len(bulkIDs) != 2 {
			t.Fatalf("AddBulk failed: ids=%v err=%v", bulkIDs, err)
		}

		expected := map[string]int64{
			jDef.ID():  1,
			jOne.ID():  1,
			jMed.ID():  400,
			jBig.ID():  5_000_000_000,
			jMax.ID():  maxSafeInt,
			bulkIDs[0]: 1,
			bulkIDs[1]: 250,
		}

		for id, want := range expected {
			var fetched *Job
			if !waitUntil(t, 10*time.Second, func() bool {
				fetched, _ = queue.GetJob(id)
				return fetched != nil
			}) {
				t.Fatalf("GetJob(%s) timed out", id)
			}
			if got := fetched.Weight(); got != want {
				t.Fatalf("GetJob(%s).Weight() = %d, want %d (raw=%#v)", id, got, want, fetched.Raw["weight"])
			}
		}

		var mu sync.Mutex
		pulled := map[string]int64{}
		var completed atomic.Int64
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			mu.Lock()
			pulled[job.ID()] = job.Weight()
			mu.Unlock()
			return "ok", nil
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      4,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 15*time.Second, func() bool { return completed.Load() == int64(len(expected)) }) {
			t.Fatalf("completed %d/%d weighted jobs", completed.Load(), len(expected))
		}
		mu.Lock()
		defer mu.Unlock()
		for id, want := range expected {
			if got, ok := pulled[id]; !ok || got != want {
				t.Fatalf("Worker pulled job %s Weight() = (%d, %v), want %d", id, got, ok, want)
			}
		}
	})

	t.Run("broker weighted rate limit enforces token budget and admits oversize job", func(t *testing.T) {
		queue := testQueue(t, "weight-tpm")
		if err := queue.SetRateLimit(100, RateLimitOptions{DurationMs: 600}); err != nil {
			t.Fatal(err)
		}

		// Token bucket capacity=100, duration=600ms (1 token per 6ms):
		// job 1 consumes 90 -> 10 left; job 2 needs 90 (deficit 80 -> ~480ms wait).
		if _, err := queue.Add("prompt-1", map[string]any{"i": 1}, JobOptions{"weight": 90}); err != nil {
			t.Fatal(err)
		}
		if _, err := queue.Add("prompt-2", map[string]any{"i": 2}, JobOptions{"weight": 90}); err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var starts []time.Time
		var weights []int64
		var completed atomic.Int64

		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			mu.Lock()
			starts = append(starts, time.Now())
			weights = append(weights, job.Weight())
			mu.Unlock()
			return "ok", nil
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      2,
			BatchSize:        2,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 15*time.Second, func() bool { return completed.Load() == 2 }) {
			t.Fatalf("weighted pair completed %d/2", completed.Load())
		}
		mu.Lock()
		if len(starts) != 2 || weights[0] != 90 || weights[1] != 90 {
			mu.Unlock()
			t.Fatalf("unexpected starts=%d weights=%v", len(starts), weights)
		}
		gap := starts[1].Sub(starts[0])
		mu.Unlock()
		if gap < 350*time.Millisecond {
			t.Fatalf("two weight=90 jobs under limit=100/600ms started only %v apart (expected ~480ms token-bucket refill)", gap)
		}

		// Oversize job (weight 250 > limit 100) must be admitted once bucket refills (never deadlock).
		if _, err := queue.Add("oversize", map[string]any{"i": 3}, JobOptions{"weight": 250}); err != nil {
			t.Fatal(err)
		}
		if !waitUntil(t, 15*time.Second, func() bool { return completed.Load() == 3 }) {
			t.Fatalf("oversize job deadlocked: completed %d/3", completed.Load())
		}
		mu.Lock()
		lastWeight := weights[2]
		mu.Unlock()
		if lastWeight != 250 {
			t.Fatalf("oversize job Weight() = %d, want 250", lastWeight)
		}
	})
}
