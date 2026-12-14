package bunqueue

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

func float64Ptr(v float64) *float64 { return &v }
func intPtr(v int) *int             { return &v }

func TestKeepJobsPolicyValidationAndAccessors(t *testing.T) {
	t.Run("nil and unset policies are valid and inactive", func(t *testing.T) {
		var nilPolicy *KeepJobsPolicy
		if err := nilPolicy.Validate(); err != nil {
			t.Fatalf("nil Validate() = %v, want nil", err)
		}
		if nilPolicy.IsActive() {
			t.Fatal("nil IsActive() = true, want false")
		}
		if nilPolicy.Clone() != nil {
			t.Fatal("nil Clone() != nil")
		}
		if _, ok := nilPolicy.Bool(); ok {
			t.Fatal("nil Bool() ok = true")
		}
		if _, ok := nilPolicy.Count(); ok {
			t.Fatal("nil Count() ok = true")
		}
		if _, ok := nilPolicy.Spec(); ok {
			t.Fatal("nil Spec() ok = true")
		}

		var zero KeepJobsPolicy
		if err := zero.Validate(); err != nil {
			t.Fatalf("zero Validate() = %v, want nil", err)
		}
		if zero.IsActive() {
			t.Fatal("zero IsActive() = true, want false")
		}
	})

	t.Run("valid policies pass validation and report IsActive accurately", func(t *testing.T) {
		cases := []struct {
			name   string
			policy *KeepJobsPolicy
			active bool
		}{
			{"bool false", KeepJobsBool(false), false},
			{"bool true", KeepJobsBool(true), true},
			{"count -1", KeepJobsCount(-1), false},
			{"count 0", KeepJobsCount(0), true},
			{"count 50", KeepJobsCount(50), true},
			{"count maxSafeInt", KeepJobsCount(int(maxSafeInt)), true},
			{"empty spec", KeepJobsSpec(KeepJobs{}), true},
			{"spec age 0", KeepJobsSpec(KeepJobs{Age: float64Ptr(0)}), true},
			{"spec fractional age", KeepJobsSpec(KeepJobs{Age: float64Ptr(30.5)}), true},
			{"spec count -1", KeepJobsSpec(KeepJobs{Count: intPtr(-1)}), true},
			{"spec count 0", KeepJobsSpec(KeepJobs{Count: intPtr(0)}), true},
			{"spec limit 1", KeepJobsSpec(KeepJobs{Limit: intPtr(1)}), true},
			{"spec full", KeepJobsSpec(KeepJobs{Age: float64Ptr(3600), Count: intPtr(100), Limit: intPtr(500)}), true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if err := tc.policy.Validate(); err != nil {
					t.Fatalf("Validate() failed: %v", err)
				}
				if got := tc.policy.IsActive(); got != tc.active {
					t.Fatalf("IsActive() = %v, want %v", got, tc.active)
				}
			})
		}
	})

	t.Run("defensive cloning isolates pointer fields", func(t *testing.T) {
		age := 60.0
		count := 10
		limit := 200
		p := KeepJobsSpec(KeepJobs{Age: &age, Count: &count, Limit: &limit})
		age = 999
		count = 999
		limit = 999

		spec, ok := p.Spec()
		if !ok {
			t.Fatal("Spec() ok = false")
		}
		if *spec.Age != 60.0 || *spec.Count != 10 || *spec.Limit != 200 {
			t.Fatalf("mutating constructor pointers affected policy: %+v", spec)
		}
		*spec.Age = 123
		*spec.Count = 123
		*spec.Limit = 123

		again, _ := p.Spec()
		if *again.Age != 60.0 || *again.Count != 10 || *again.Limit != 200 {
			t.Fatalf("mutating Spec() return affected policy: %+v", again)
		}
	})

	t.Run("invalid policies fail validation", func(t *testing.T) {
		cases := []struct {
			name   string
			policy *KeepJobsPolicy
			want   string
		}{
			{"count -2", KeepJobsCount(-2), "integer >= -1"},
			{"count -100", KeepJobsCount(-100), "integer >= -1"},
			{"spec age negative", KeepJobsSpec(KeepJobs{Age: float64Ptr(-0.1)}), ".age"},
			{"spec age NaN", KeepJobsSpec(KeepJobs{Age: float64Ptr(math.NaN())}), ".age"},
			{"spec age +Inf", KeepJobsSpec(KeepJobs{Age: float64Ptr(math.Inf(1))}), ".age"},
			{"spec age -Inf", KeepJobsSpec(KeepJobs{Age: float64Ptr(math.Inf(-1))}), ".age"},
			{"spec count -2", KeepJobsSpec(KeepJobs{Count: intPtr(-2)}), ".count"},
			{"spec limit 0", KeepJobsSpec(KeepJobs{Limit: intPtr(0)}), ".limit"},
			{"spec limit -1", KeepJobsSpec(KeepJobs{Limit: intPtr(-1)}), ".limit"},
		}
		if int64(math.MaxInt) > maxSafeInt {
			over := int(maxSafeInt + 1)
			cases = append(cases,
				struct {
					name   string
					policy *KeepJobsPolicy
					want   string
				}{"count > maxSafeInt", KeepJobsCount(over), "integer >= -1"},
				struct {
					name   string
					policy *KeepJobsPolicy
					want   string
				}{"spec count > maxSafeInt", KeepJobsSpec(KeepJobs{Count: &over}), ".count"},
				struct {
					name   string
					policy *KeepJobsPolicy
					want   string
				}{"spec limit > maxSafeInt", KeepJobsSpec(KeepJobs{Limit: &over}), ".limit"},
			)
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := tc.policy.Validate()
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
				}
			})
		}
	})
}

func TestKeepJobsPolicyJSONAndMsgpackWireMarshaling(t *testing.T) {
	cases := []struct {
		name     string
		policy   *KeepJobsPolicy
		wantJSON string
	}{
		{"bool true", KeepJobsBool(true), `true`},
		{"bool false", KeepJobsBool(false), `false`},
		{"count -1", KeepJobsCount(-1), `-1`},
		{"count 0", KeepJobsCount(0), `0`},
		{"count 42", KeepJobsCount(42), `42`},
		{"spec empty", KeepJobsSpec(KeepJobs{}), `{}`},
		{"spec zero age and count preserved, nil limit omitted", KeepJobsSpec(KeepJobs{Age: float64Ptr(0), Count: intPtr(0)}), `{"age":0,"count":0}`},
		{"spec age and limit only", KeepJobsSpec(KeepJobs{Age: float64Ptr(3600.5), Limit: intPtr(250)}), `{"age":3600.5,"limit":250}`},
		{"spec all fields", KeepJobsSpec(KeepJobs{Age: float64Ptr(60), Count: intPtr(10), Limit: intPtr(500)}), `{"age":60,"count":10,"limit":500}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// JSON marshal both pointer and value forms.
			rawPtr, err := json.Marshal(tc.policy)
			if err != nil {
				t.Fatalf("json.Marshal(ptr) failed: %v", err)
			}
			if string(rawPtr) != tc.wantJSON {
				t.Fatalf("json.Marshal(ptr) = %s, want %s", rawPtr, tc.wantJSON)
			}
			rawVal, err := json.Marshal(*tc.policy)
			if err != nil {
				t.Fatalf("json.Marshal(val) failed: %v", err)
			}
			if string(rawVal) != tc.wantJSON {
				t.Fatalf("json.Marshal(val) = %s, want %s", rawVal, tc.wantJSON)
			}

			// JSON round-trip.
			var decodedJSON KeepJobsPolicy
			if err := json.Unmarshal(rawPtr, &decodedJSON); err != nil {
				t.Fatalf("json.Unmarshal failed: %v", err)
			}
			reJSON, err := json.Marshal(decodedJSON)
			if err != nil || string(reJSON) != tc.wantJSON {
				t.Fatalf("JSON round-trip = %s (err=%v), want %s", reJSON, err, tc.wantJSON)
			}

			// Msgpack marshal & unmarshal round-trip.
			mpBytes, err := msgpack.Marshal(tc.policy)
			if err != nil {
				t.Fatalf("msgpack.Marshal(ptr) failed: %v", err)
			}
			var decodedMP KeepJobsPolicy
			if err := msgpack.Unmarshal(mpBytes, &decodedMP); err != nil {
				t.Fatalf("msgpack.Unmarshal failed: %v", err)
			}
			reMPJSON, err := json.Marshal(decodedMP)
			if err != nil || string(reMPJSON) != tc.wantJSON {
				t.Fatalf("msgpack round-trip -> JSON = %s (err=%v), want %s", reMPJSON, err, tc.wantJSON)
			}

			// Direct encodeFrame (jsSafe fast path) produces identical wire shape.
			frameBytes, err := encodeFrame(map[string]any{"p": tc.policy, "v": *tc.policy})
			if err != nil {
				t.Fatalf("encodeFrame failed: %v", err)
			}
			var decodedFrame map[string]any
			if err := msgpack.Unmarshal(frameBytes, &decodedFrame); err != nil {
				t.Fatalf("msgpack.Unmarshal(frame) failed: %v", err)
			}
			pWire, err := json.Marshal(decodedFrame["p"])
			if err != nil || string(pWire) != tc.wantJSON {
				t.Fatalf("encodeFrame ptr = %s (err=%v), want %s", pWire, err, tc.wantJSON)
			}
			vWire, err := json.Marshal(decodedFrame["v"])
			if err != nil || string(vWire) != tc.wantJSON {
				t.Fatalf("encodeFrame val = %s (err=%v), want %s", vWire, err, tc.wantJSON)
			}
		})
	}

	t.Run("nil pointer and zero value marshal to null", func(t *testing.T) {
		var nilPtr *KeepJobsPolicy
		if raw, err := json.Marshal(nilPtr); err != nil || string(raw) != "null" {
			t.Fatalf("json.Marshal(nilPtr) = %s (err=%v), want null", raw, err)
		}
		var zero KeepJobsPolicy
		if raw, err := json.Marshal(zero); err != nil || string(raw) != "null" {
			t.Fatalf("json.Marshal(zero) = %s (err=%v), want null", raw, err)
		}
		var unmarshaled KeepJobsPolicy
		if err := json.Unmarshal([]byte("null"), &unmarshaled); err != nil {
			t.Fatalf("json.Unmarshal(null) failed: %v", err)
		}
		if unmarshaled.IsActive() {
			t.Fatal("unmarshaled null policy must be inactive")
		}
	})

	t.Run("invalid policies fail JSON and msgpack marshal", func(t *testing.T) {
		bad := []*KeepJobsPolicy{
			KeepJobsCount(-2),
			KeepJobsSpec(KeepJobs{Age: float64Ptr(-1)}),
			KeepJobsSpec(KeepJobs{Age: float64Ptr(math.NaN())}),
			KeepJobsSpec(KeepJobs{Age: float64Ptr(math.Inf(1))}),
			KeepJobsSpec(KeepJobs{Count: intPtr(-5)}),
			KeepJobsSpec(KeepJobs{Limit: intPtr(0)}),
		}
		for _, p := range bad {
			if _, err := json.Marshal(p); err == nil {
				t.Fatalf("json.Marshal(%#v) succeeded, want error", p)
			}
			if _, err := msgpack.Marshal(p); err == nil {
				t.Fatalf("msgpack.Marshal(%#v) succeeded, want error", p)
			}
		}
	})

	t.Run("jsSafe encodes maxSafeInt count as float64 on wire", func(t *testing.T) {
		raw, err := encodeFrame(map[string]any{"removeOnComplete": KeepJobsCount(int(maxSafeInt))})
		if err != nil {
			t.Fatalf("encodeFrame failed: %v", err)
		}
		var decoded map[string]any
		if err := msgpack.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("msgpack.Unmarshal failed: %v", err)
		}
		f, ok := decoded["removeOnComplete"].(float64)
		if !ok || f != float64(maxSafeInt) {
			t.Fatalf("decoded maxSafeInt = %T(%#v), want float64(%d)", decoded["removeOnComplete"], decoded["removeOnComplete"], maxSafeInt)
		}
	})
}

func TestKeepJobsQueueFlowAndSchedulerWire(t *testing.T) {
	proxy := startRealTCPProxy(t, shared.port, nil, nil)
	queue := NewQueue(uniqueName("retention-wire"), Options{Host: "127.0.0.1", Port: proxy.port})
	t.Cleanup(func() {
		_ = queue.Obliterate()
		queue.Close()
	})

	cursor := 0
	resetCaptured := func() []map[string]any {
		all := proxy.Commands()
		out := all[cursor:]
		cursor = len(all)
		return out
	}

	t.Run("Queue.Add serializes all policy shapes and rejects invalid before I/O", func(t *testing.T) {
		resetCaptured()
		if _, err := queue.Add("a", nil, JobOptions{
			"removeOnComplete": KeepJobsBool(true),
			"removeOnFail":     KeepJobsCount(5),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := queue.Add("b", nil, JobOptions{
			"removeOnComplete": KeepJobsSpec(KeepJobs{Age: float64Ptr(60), Count: intPtr(10), Limit: intPtr(50)}),
			"removeOnFail":     KeepJobs{Count: intPtr(0)},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := queue.Add("c", nil, JobOptions{
			"removeOnComplete": map[string]any{"age": 120, "limit": 20},
			"removeOnFail":     0,
		}); err != nil {
			t.Fatal(err)
		}
		captured := resetCaptured()
		if len(captured) != 3 {
			t.Fatalf("captured %d PUSH commands, want 3", len(captured))
		}
		if captured[0]["removeOnComplete"] != true || asInt(captured[0]["removeOnFail"]) != 5 {
			t.Fatalf("PUSH[0] = (%#v, %#v)", captured[0]["removeOnComplete"], captured[0]["removeOnFail"])
		}
		roc1 := asMap(captured[1]["removeOnComplete"])
		if roc1["age"] != float64(60) || asInt(roc1["count"]) != 10 || asInt(roc1["limit"]) != 50 {
			t.Fatalf("PUSH[1].removeOnComplete = %#v", roc1)
		}
		rof1 := asMap(captured[1]["removeOnFail"])
		if _, hasAge := rof1["age"]; hasAge || asInt(rof1["count"]) != 0 {
			t.Fatalf("PUSH[1].removeOnFail = %#v", rof1)
		}
		roc2 := asMap(captured[2]["removeOnComplete"])
		if roc2["age"] != float64(120) || asInt(roc2["limit"]) != 20 {
			t.Fatalf("PUSH[2].removeOnComplete = %#v", roc2)
		}
		if asInt(captured[2]["removeOnFail"]) != 0 {
			t.Fatalf("PUSH[2].removeOnFail = %#v, want 0", captured[2]["removeOnFail"])
		}

		// Invalid policies must fail locally with 0 broker frames.
		invalidOpts := []JobOptions{
			{"removeOnComplete": -2},
			{"removeOnComplete": 1.5},
			{"removeOnComplete": "yes"},
			{"removeOnComplete": KeepJobsCount(-2)},
			{"removeOnComplete": KeepJobsSpec(KeepJobs{Age: float64Ptr(-1)})},
			{"removeOnComplete": KeepJobsSpec(KeepJobs{Age: float64Ptr(math.NaN())})},
			{"removeOnComplete": KeepJobsSpec(KeepJobs{Limit: intPtr(0)})},
			{"removeOnFail": map[string]any{"count": -2}},
			{"removeOnFail": map[string]any{"limit": 0}},
			{"removeOnFail": map[string]any{"age": math.Inf(1)}},
			{"removeOnFail": map[string]any{"unknown": 1}},
		}
		for _, opts := range invalidOpts {
			if _, err := queue.Add("bad", nil, opts); err == nil {
				t.Fatalf("Queue.Add(%#v) succeeded, want validation error", opts)
			}
		}
		if leaked := resetCaptured(); len(leaked) != 0 {
			t.Fatalf("invalid Queue.Add sent %d frames, want 0", len(leaked))
		}
	})

	t.Run("Queue.AddBulk serializes retention and rejects invalid before I/O", func(t *testing.T) {
		resetCaptured()
		ids, err := queue.AddBulk([]BulkEntry{
			{Name: "e1", Data: 1, Opts: JobOptions{"removeOnComplete": KeepJobsCount(3)}},
			{Name: "e2", Data: 2, Opts: JobOptions{"removeOnFail": KeepJobsSpec(KeepJobs{Age: float64Ptr(30)})}},
		})
		if err != nil || len(ids) != 2 {
			t.Fatalf("AddBulk failed: ids=%v err=%v", ids, err)
		}
		captured := resetCaptured()
		if len(captured) != 1 {
			t.Fatalf("captured %d commands, want 1", len(captured))
		}
		jobs := asSlice(captured[0]["jobs"])
		if asInt(asMap(jobs[0])["removeOnComplete"]) != 3 {
			t.Fatalf("PUSHB[0].removeOnComplete = %#v, want 3", asMap(jobs[0])["removeOnComplete"])
		}
		if asMap(asMap(jobs[1])["removeOnFail"])["age"] != float64(30) {
			t.Fatalf("PUSHB[1].removeOnFail = %#v, want {age:30}", asMap(jobs[1])["removeOnFail"])
		}

		if _, err := queue.AddBulk([]BulkEntry{
			{Name: "ok", Data: 1, Opts: JobOptions{"removeOnComplete": true}},
			{Name: "bad", Data: 2, Opts: JobOptions{"removeOnComplete": KeepJobsSpec(KeepJobs{Limit: intPtr(0)})}},
		}); err == nil {
			t.Fatal("AddBulk with invalid limit succeeded, want error")
		}
		if leaked := resetCaptured(); len(leaked) != 0 {
			t.Fatalf("invalid AddBulk sent %d frames, want 0", len(leaked))
		}
	})

	t.Run("FlowProducer serializes retention and rejects invalid before I/O", func(t *testing.T) {
		resetCaptured()
		flowQueue := testQueue(t, "retention-flow")
		producer := NewFlowProducer(Options{Host: "127.0.0.1", Port: proxy.port})
		defer producer.Close()

		if _, err := producer.Add(FlowJob{
			Name: "bad", QueueName: flowQueue.Name, Opts: JobOptions{"removeOnFail": KeepJobsCount(-2)},
		}); err == nil {
			t.Fatal("FlowProducer.Add accepted invalid removeOnFail")
		}
		if captured := resetCaptured(); len(captured) != 0 {
			t.Fatalf("invalid FlowProducer.Add made %d calls, want 0", len(captured))
		}

		if _, err := producer.Add(FlowJob{
			Name:      "parent",
			QueueName: flowQueue.Name,
			Opts:      JobOptions{"removeOnComplete": KeepJobsCount(5)},
			Children: []FlowJob{{
				Name:      "child",
				QueueName: flowQueue.Name,
				Opts:      JobOptions{"removeOnFail": KeepJobsSpec(KeepJobs{Age: float64Ptr(15), Limit: intPtr(10)})},
			}},
		}); err != nil {
			t.Fatalf("FlowProducer.Add failed: %v", err)
		}
		captured := resetCaptured()
		if len(captured) != 1 || asString(captured[0]["cmd"]) != "PUSHF" {
			t.Fatalf("captured flow commands = %#v, want 1 PUSHF", captured)
		}
		planned := asSlice(captured[0]["jobs"])
		childInput := asMap(asMap(planned[0])["input"])
		parentInput := asMap(asMap(planned[1])["input"])
		if asMap(childInput["removeOnFail"])["age"] != float64(15) || asInt(asMap(childInput["removeOnFail"])["limit"]) != 10 {
			t.Fatalf("child removeOnFail = %#v", childInput["removeOnFail"])
		}
		if asInt(parentInput["removeOnComplete"]) != 5 {
			t.Fatalf("parent removeOnComplete = %#v, want 5", parentInput["removeOnComplete"])
		}
	})

	t.Run("UpsertJobScheduler serializes KeepJobs and rejects invalid before I/O", func(t *testing.T) {
		resetCaptured()
		schedID := uniqueName("sched-retention")
		t.Cleanup(func() { _ = queue.RemoveJobScheduler(schedID) })
		err := queue.UpsertJobScheduler(schedID, SchedulerRepeat{EveryMs: 60_000}, SchedulerTemplate{
			Name: "tick",
			Data: map[string]any{"k": 1},
			Opts: JobOptions{
				"removeOnComplete": KeepJobsSpec(KeepJobs{Count: intPtr(10), Limit: intPtr(100)}),
				"removeOnFail":     KeepJobsCount(2),
			},
		})
		if err != nil {
			t.Fatalf("UpsertJobScheduler failed: %v", err)
		}
		captured := resetCaptured()
		if len(captured) != 1 {
			t.Fatalf("captured %d Cron commands, want 1", len(captured))
		}
		jobOpts := asMap(captured[0]["jobOptions"])
		roc := asMap(jobOpts["removeOnComplete"])
		if asInt(roc["count"]) != 10 || asInt(roc["limit"]) != 100 {
			t.Fatalf("Cron jobOptions.removeOnComplete = %#v", roc)
		}
		if asInt(jobOpts["removeOnFail"]) != 2 {
			t.Fatalf("Cron jobOptions.removeOnFail = %#v, want 2", jobOpts["removeOnFail"])
		}

		if err := queue.UpsertJobScheduler(uniqueName("sched-bad"), SchedulerRepeat{EveryMs: 60_000}, SchedulerTemplate{
			Name: "tick",
			Opts: JobOptions{"removeOnComplete": KeepJobsSpec(KeepJobs{Age: float64Ptr(-5)})},
		}); err == nil {
			t.Fatal("UpsertJobScheduler accepted negative age")
		}
		if leaked := resetCaptured(); len(leaked) != 0 {
			t.Fatalf("invalid UpsertJobScheduler sent %d frames, want 0", len(leaked))
		}
	})
}

func TestWorkerRetentionValidationAndWireForwarding(t *testing.T) {
	t.Run("invalid worker retention rejects Run and pollOnce with zero I/O", func(t *testing.T) {
		cases := []struct {
			name string
			opts WorkerOptions
			want string
		}{
			{"invalid removeOnComplete count", WorkerOptions{RemoveOnComplete: KeepJobsCount(-2)}, "removeOnComplete"},
			{"invalid removeOnComplete age", WorkerOptions{RemoveOnComplete: KeepJobsSpec(KeepJobs{Age: float64Ptr(-1)})}, "removeOnComplete.age"},
			{"invalid removeOnComplete NaN", WorkerOptions{RemoveOnComplete: KeepJobsSpec(KeepJobs{Age: float64Ptr(math.NaN())})}, "removeOnComplete.age"},
			{"invalid removeOnComplete limit", WorkerOptions{RemoveOnComplete: KeepJobsSpec(KeepJobs{Limit: intPtr(0)})}, "removeOnComplete.limit"},
			{"invalid removeOnFail count", WorkerOptions{RemoveOnFail: KeepJobsCount(-3)}, "removeOnFail"},
			{"invalid removeOnFail limit", WorkerOptions{RemoveOnFail: KeepJobsSpec(KeepJobs{Limit: intPtr(0)})}, "removeOnFail.limit"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				proxy := startRealTCPProxy(t, shared.port, nil, nil)
				tc.opts.Host = "127.0.0.1"
				tc.opts.Port = proxy.port
				tc.opts.PollTimeoutMs = -1
				tc.opts.DisableHeartbeat = true

				w := NewWorker(uniqueName("ret-invalid"), func(*Job) (any, error) { return nil, nil }, tc.opts)
				defer w.Close()
				if w.RemoveOnComplete() != nil || w.RemoveOnFail() != nil {
					t.Fatal("invalid worker exposed non-nil retention getters")
				}
				if err := w.Run(); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Run() = %v, want error containing %q", err, tc.want)
				}
				if err := w.pollOnce(); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("pollOnce() = %v, want error containing %q", err, tc.want)
				}
				if got := len(proxy.Commands()); got != 0 {
					t.Fatalf("invalid worker sent %d frames, want 0", got)
				}
			})
		}
	})

	t.Run("ACK forwards active removeOnComplete and omits inactive policies", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			policy  *KeepJobsPolicy
			present bool
			want    string
		}{
			{"nil omitted", nil, false, ""},
			{"false omitted", KeepJobsBool(false), false, ""},
			{"count -1 omitted", KeepJobsCount(-1), false, ""},
			{"bool true forwarded", KeepJobsBool(true), true, `true`},
			{"count 0 forwarded", KeepJobsCount(0), true, `0`},
			{"count 5 forwarded", KeepJobsCount(5), true, `5`},
			{"spec forwarded", KeepJobsSpec(KeepJobs{Age: float64Ptr(60), Count: intPtr(10), Limit: intPtr(50)}), true, `{"age":60,"count":10,"limit":50}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q := testQueue(t, "ret-ack")
				added, err := q.Add("j", nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				pulled, err := q.Connection.Call(map[string]any{
					"cmd": "PULL", "queue": q.Name, "owner": "ret-ack-test", "timeout": 2000,
				})
				if err != nil {
					t.Fatal(err)
				}
				tok := asString(pulled["token"])

				proxy := startRealTCPProxy(t, shared.port, nil, nil)
				w := NewWorker(q.Name, func(*Job) (any, error) { return "done", nil }, WorkerOptions{
					Host:             "127.0.0.1",
					Port:             proxy.port,
					DisableHeartbeat: true,
					RemoveOnComplete: tc.policy,
				})
				defer w.Close()

				applied, err := w.ackJob(1, added.ID(), "done", tok)
				if err != nil || !applied {
					t.Fatalf("ackJob failed: applied=%v err=%v", applied, err)
				}
				var ackCmd map[string]any
				for _, cmd := range proxy.Commands() {
					if asString(cmd["cmd"]) == "ACK" {
						ackCmd = cmd
						break
					}
				}
				if ackCmd == nil {
					t.Fatal("proxy did not observe ACK")
				}
				val, present := ackCmd["removeOnComplete"]
				if present != tc.present {
					t.Fatalf("ACK removeOnComplete present=%v (%#v), want %v", present, val, tc.present)
				}
				if tc.present {
					raw, _ := json.Marshal(val)
					if string(raw) != tc.want {
						t.Fatalf("ACK removeOnComplete = %s, want %s", raw, tc.want)
					}
				}
			})
		}
	})

	pullTwoActive := func(t *testing.T, prefix string) (*Queue, []pendingAck) {
		t.Helper()
		q := testQueue(t, prefix)
		if _, err := q.AddBulk([]BulkEntry{{Name: "j1", Data: 1}, {Name: "j2", Data: 2}}); err != nil {
			t.Fatal(err)
		}
		pulled, err := q.Connection.Call(map[string]any{
			"cmd": "PULLB", "queue": q.Name, "count": 2, "owner": "ret-ackb-test", "timeout": 2000,
		})
		if err != nil {
			t.Fatal(err)
		}
		jobs := asSlice(pulled["jobs"])
		tokens := asSlice(pulled["tokens"])
		if len(jobs) != 2 || len(tokens) != 2 {
			t.Fatalf("expected 2 pulled jobs, got %d/%d", len(jobs), len(tokens))
		}
		return q, []pendingAck{
			{id: asString(asMap(jobs[0])["id"]), result: "r1", token: asString(tokens[0]), done: make(chan ackResult, 1)},
			{id: asString(asMap(jobs[1])["id"]), result: "r2", token: asString(tokens[1]), done: make(chan ackResult, 1)},
		}
	}

	t.Run("ACKB forwards removeOnCompletes and preserves policy on single-ACK fallback", func(t *testing.T) {
		for _, failBatch := range []bool{false, true} {
			name := "batch"
			if failBatch {
				name = "fallback-to-single-ack"
			}
			t.Run(name, func(t *testing.T) {
				q, batch := pullTwoActive(t, "ret-ackb")
				var mu sync.Mutex
				var ackbCmd map[string]any
				var fallbackAcks []map[string]any
				proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
					mu.Lock()
					defer mu.Unlock()
					switch cmd {
					case "ACKB":
						ackbCmd = req
						if failBatch {
							return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Invalid lock token"}}
						}
					case "ACK":
						fallbackAcks = append(fallbackAcks, req)
					}
					return proxyAction{kind: proxyForward}
				}, nil)

				policy := KeepJobsSpec(KeepJobs{Count: intPtr(2), Limit: intPtr(25)})
				w := NewWorker(q.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
					Host:             "127.0.0.1",
					Port:             proxy.port,
					DisableHeartbeat: true,
					RemoveOnComplete: policy,
				})
				defer w.Close()

				w.flushAckBatch(batch)
				for i, item := range batch {
					res := <-item.done
					if res.err != nil || !res.applied {
						t.Fatalf("batch[%d] outcome = %+v", i, res)
					}
				}

				mu.Lock()
				defer mu.Unlock()
				if ackbCmd == nil {
					t.Fatal("proxy did not observe ACKB")
				}
				policies := asSlice(ackbCmd["removeOnCompletes"])
				if len(policies) != 2 {
					t.Fatalf("ACKB removeOnCompletes len = %d, want 2 (%#v)", len(policies), ackbCmd["removeOnCompletes"])
				}
				for i, rawPolicy := range policies {
					b, _ := json.Marshal(rawPolicy)
					if string(b) != `{"count":2,"limit":25}` {
						t.Fatalf("ACKB removeOnCompletes[%d] = %s, want {\"count\":2,\"limit\":25}", i, b)
					}
				}
				if failBatch {
					if len(fallbackAcks) != 2 {
						t.Fatalf("fallback ACKs = %d, want 2", len(fallbackAcks))
					}
					for i, cmd := range fallbackAcks {
						b, _ := json.Marshal(cmd["removeOnComplete"])
						if string(b) != `{"count":2,"limit":25}` {
							t.Fatalf("fallback ACK[%d] removeOnComplete = %s, want {\"count\":2,\"limit\":25}", i, b)
						}
					}
				}
			})
		}

		// Inactive policy omits removeOnCompletes from ACKB.
		qOff, batch := pullTwoActive(t, "ret-ackb-off")
		proxy := startRealTCPProxy(t, shared.port, nil, nil)
		w := NewWorker(qOff.Name, func(*Job) (any, error) { return "ok", nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             proxy.port,
			DisableHeartbeat: true,
			RemoveOnComplete: KeepJobsBool(false),
		})
		defer w.Close()
		w.flushAckBatch(batch)
		<-batch[0].done
		<-batch[1].done
		var ackbCmd map[string]any
		for _, cmd := range proxy.Commands() {
			if asString(cmd["cmd"]) == "ACKB" {
				ackbCmd = cmd
				break
			}
		}
		if ackbCmd == nil {
			t.Fatal("proxy did not observe ACKB")
		}
		if _, present := ackbCmd["removeOnCompletes"]; present {
			t.Fatalf("inactive policy must omit removeOnCompletes, got %#v", ackbCmd["removeOnCompletes"])
		}
	})

	t.Run("FAIL forwards active removeOnFail and omits inactive policies", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			policy  *KeepJobsPolicy
			present bool
			want    string
		}{
			{"nil omitted", nil, false, ""},
			{"false omitted", KeepJobsBool(false), false, ""},
			{"count -1 omitted", KeepJobsCount(-1), false, ""},
			{"bool true forwarded", KeepJobsBool(true), true, `true`},
			{"count 0 forwarded", KeepJobsCount(0), true, `0`},
			{"spec forwarded", KeepJobsSpec(KeepJobs{Age: float64Ptr(120), Count: intPtr(3)}), true, `{"age":120,"count":3}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q := testQueue(t, "ret-fail")
				if _, err := q.Add("f", nil, JobOptions{"attempts": 1}); err != nil {
					t.Fatal(err)
				}
				pulled, err := q.Connection.Call(map[string]any{
					"cmd": "PULL", "queue": q.Name, "owner": "ret-fail-test", "timeout": 2000,
				})
				if err != nil {
					t.Fatal(err)
				}
				raw := asMap(pulled["job"])
				tok := asString(pulled["token"])

				proxy := startRealTCPProxy(t, shared.port, nil, nil)
				failedEvent := make(chan struct{}, 1)
				w := NewWorker(q.Name, func(*Job) (any, error) { return nil, errors.New("boom") }, WorkerOptions{
					Host:             "127.0.0.1",
					Port:             proxy.port,
					DisableHeartbeat: true,
					RemoveOnFail:     tc.policy,
				})
				defer w.Close()
				w.On("failed", func(...any) { failedEvent <- struct{}{} })

				job := newJob(raw, w.commandConnection, tok)
				w.failJob(1, job, tok, errors.New("boom"), raw, func() {})
				select {
				case <-failedEvent:
				case <-time.After(5 * time.Second):
					t.Fatal("failed event not emitted")
				}

				var failCmd map[string]any
				for _, cmd := range proxy.Commands() {
					if asString(cmd["cmd"]) == "FAIL" {
						failCmd = cmd
						break
					}
				}
				if failCmd == nil {
					t.Fatal("proxy did not observe FAIL")
				}
				val, present := failCmd["removeOnFail"]
				if present != tc.present {
					t.Fatalf("FAIL removeOnFail present=%v (%#v), want %v", present, val, tc.present)
				}
				if tc.present {
					b, _ := json.Marshal(val)
					if string(b) != tc.want {
						t.Fatalf("FAIL removeOnFail = %s, want %s", b, tc.want)
					}
				}
			})
		}
	})
}

func TestKeepJobsRetentionBrokerE2E(t *testing.T) {
	if shared == nil {
		t.Skip("requires live broker (BUNQUEUE_TEST_UNIT_ONLY=1)")
	}

	t.Run("worker RemoveOnComplete count keeps newest 2 completed jobs", func(t *testing.T) {
		queue := testQueue(t, "retention-worker-complete")
		var ids []string
		for i := range 5 {
			job, err := queue.Add(fmt.Sprintf("job-%d", i), map[string]any{"i": i}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, job.ID())
		}

		var completed atomic.Int64
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			return job.ID(), nil
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      1,
			BatchSize:        1,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
			RemoveOnComplete: KeepJobsCount(2),
		})
		worker.On("completed", func(...any) { completed.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 15*time.Second, func() bool { return completed.Load() == 5 }) {
			t.Fatalf("completed %d/5 jobs", completed.Load())
		}
		if !waitUntil(t, 5*time.Second, func() bool {
			counts, err := queue.GetJobCounts()
			return err == nil && counts["completed"] == 2
		}) {
			counts, _ := queue.GetJobCounts()
			t.Fatalf("expected 2 retained completed jobs, got counts=%v", counts)
		}
		for _, oldID := range ids[:3] {
			state, err := queue.GetState(oldID)
			if err != nil {
				t.Fatal(err)
			}
			if state != "unknown" {
				t.Fatalf("pruned job %s state = %q, want unknown", oldID, state)
			}
		}
		for _, keptID := range ids[3:] {
			state, err := queue.GetState(keptID)
			if err != nil {
				t.Fatal(err)
			}
			if state != "completed" {
				t.Fatalf("kept job %s state = %q, want completed", keptID, state)
			}
		}
	})

	t.Run("worker RemoveOnFail count removes oldest failed jobs", func(t *testing.T) {
		queue := testQueue(t, "retention-worker-fail")
		for i := range 4 {
			if _, err := queue.Add(fmt.Sprintf("fail-%d", i), map[string]any{"i": i}, JobOptions{"attempts": 1}); err != nil {
				t.Fatal(err)
			}
		}

		var failed atomic.Int64
		worker := NewWorker(queue.Name, func(job *Job) (any, error) {
			return nil, errors.New("expected failure")
		}, WorkerOptions{
			Port:             shared.port,
			Concurrency:      1,
			BatchSize:        1,
			PollTimeoutMs:    200,
			DisableHeartbeat: true,
			RemoveOnFail:     KeepJobsSpec(KeepJobs{Count: intPtr(1), Limit: intPtr(10)}),
		})
		worker.On("failed", func(...any) { failed.Add(1) })
		startWorker(t, worker)

		if !waitUntil(t, 15*time.Second, func() bool { return failed.Load() == 4 }) {
			t.Fatalf("failed %d/4 jobs", failed.Load())
		}
		if !waitUntil(t, 5*time.Second, func() bool {
			counts, err := queue.GetJobCounts()
			return err == nil && counts["failed"] == 1
		}) {
			counts, _ := queue.GetJobCounts()
			t.Fatalf("expected 1 retained failed job, got counts=%v", counts)
		}
	})
}
