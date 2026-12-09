package bunqueue

import (
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerPullTagsNormalizationAndDefensiveCopy(t *testing.T) {
	t.Run("nil receiver returns nil", func(t *testing.T) {
		var w *Worker
		if got := w.Tags(); got != nil {
			t.Fatalf("(*Worker)(nil).Tags() = %#v, want nil", got)
		}
	})

	t.Run("nil and empty default to unfiltered nil", func(t *testing.T) {
		for _, input := range [][]string{nil, {}} {
			w := NewWorker("pull-tags-empty", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
				Host: "127.0.0.1", Port: 1, Tags: input, DisableHeartbeat: true,
			})
			if w.tagsErr != nil {
				t.Fatalf("input %#v produced unexpected tagsErr: %v", input, w.tagsErr)
			}
			if got := w.Tags(); got != nil {
				t.Fatalf("input %#v -> Tags() = %#v, want nil", input, got)
			}
		}
	})

	t.Run("deduplicates preserving first-seen order", func(t *testing.T) {
		w := NewWorker("pull-tags-dedup", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             1,
			Tags:             []string{"gpu:h100", "region:eu", "gpu:h100", "model:llama3", "region:eu"},
			DisableHeartbeat: true,
		})
		want := []string{"gpu:h100", "region:eu", "model:llama3"}
		if !slices.Equal(w.Tags(), want) {
			t.Fatalf("Tags() = %#v, want %#v", w.Tags(), want)
		}
	})

	t.Run("copies input and getter output defensively", func(t *testing.T) {
		input := []string{"gpu:h100", "region:eu"}
		w := NewWorker("pull-tags-copy", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host: "127.0.0.1", Port: 1, Tags: input, DisableHeartbeat: true,
		})
		input[0] = "mutated-input"
		got := w.Tags()
		want := []string{"gpu:h100", "region:eu"}
		if !slices.Equal(got, want) {
			t.Fatalf("after mutating input: Tags() = %#v, want %#v", got, want)
		}
		got[1] = "mutated-output"
		if !slices.Equal(w.Tags(), want) {
			t.Fatalf("after mutating getter output: Tags() = %#v, want %#v", w.Tags(), want)
		}
	})

	t.Run("accepts exact 64 tags and 256 UTF-16 code unit boundaries", func(t *testing.T) {
		tags64 := make([]string, 64)
		for i := range tags64 {
			tags64[i] = fmt.Sprintf("cap:%02d", i)
		}
		w64 := NewWorker("pull-tags-64", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host: "127.0.0.1", Port: 1, Tags: tags64, DisableHeartbeat: true,
		})
		if w64.tagsErr != nil || !slices.Equal(w64.Tags(), tags64) {
			t.Fatalf("64 tags failed: err=%v len=%d", w64.tagsErr, len(w64.Tags()))
		}

		ascii256 := strings.Repeat("a", 256)
		bmp256 := strings.Repeat("é", 256)
		emoji256 := strings.Repeat("🚀", 128) // 128 surrogate pairs = 256 UTF-16 code units
		wMax := NewWorker("pull-tags-256", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             1,
			Tags:             []string{ascii256, bmp256, emoji256},
			DisableHeartbeat: true,
		})
		if wMax.tagsErr != nil || !slices.Equal(wMax.Tags(), []string{ascii256, bmp256, emoji256}) {
			t.Fatalf("256-unit tags failed: err=%v got=%d", wMax.tagsErr, len(wMax.Tags()))
		}
	})
}

func TestWorkerPullTagsValidationRejectsBeforeTransport(t *testing.T) {
	tooManyDistinct := make([]string, 65)
	for i := range tooManyDistinct {
		tooManyDistinct[i] = fmt.Sprintf("tag-%d", i)
	}
	tooManyDuplicate := make([]string, 65)
	for i := range tooManyDuplicate {
		tooManyDuplicate[i] = "gpu:h100"
	}

	cases := []struct {
		name string
		tags []string
		want string
	}{
		{"single empty string", []string{""}, "1..256 characters"},
		{"empty mixed with valid", []string{"gpu:h100", ""}, "tags[1] must be 1..256 characters"},
		{"nul byte only", []string{"\x00"}, "NUL"},
		{"nul byte embedded", []string{"gpu:h100", "region\x00eu"}, "tags[1] must not contain NUL"},
		{"ascii over 256", []string{strings.Repeat("a", 257)}, "1..256 characters"},
		{"bmp over 256", []string{strings.Repeat("é", 257)}, "1..256 characters"},
		{"surrogate pair over 256 utf16 units", []string{strings.Repeat("🚀", 129)}, "1..256 characters"},
		{"over 64 distinct", tooManyDistinct, "at most 64 entries"},
		{"over 64 even with duplicates", tooManyDuplicate, "at most 64 entries"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var frames atomic.Int64
			broker := startFakeBroker(t, func(_ int64, _ map[string]any, _ net.Conn) (map[string]any, bool) {
				frames.Add(1)
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			})

			w := NewWorker("pull-tags-invalid", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             broker.port,
				PollTimeoutMs:    -1,
				Tags:             tc.tags,
				DisableHeartbeat: true,
			})
			defer w.Close()

			if got := w.Tags(); got != nil {
				t.Fatalf("invalid tags exposed non-nil Tags(): %#v", got)
			}
			runErr := w.Run()
			if runErr == nil || !strings.Contains(runErr.Error(), tc.want) {
				t.Fatalf("Run() error = %v, want substring %q", runErr, tc.want)
			}
			pollErr := w.pollOnce()
			if pollErr == nil || !strings.Contains(pollErr.Error(), tc.want) {
				t.Fatalf("pollOnce() error = %v, want substring %q", pollErr, tc.want)
			}
			if frames.Load() != 0 {
				t.Fatalf("invalid tags sent %d wire frames before rejecting, want 0", frames.Load())
			}
		})
	}
}

func TestWorkerPullTagsWireEncoding(t *testing.T) {
	capturePullB := func(t *testing.T, opts WorkerOptions, mutate func(w *Worker)) map[string]any {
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
		opts.PollTimeoutMs = -1
		opts.DisableHeartbeat = true

		w := NewWorker("pull-tags-wire", func(*Job) (any, error) { return nil, nil }, opts)
		defer w.Close()
		if mutate != nil {
			mutate(w)
		}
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

	t.Run("omitted when nil", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{}, nil)
		if _, ok := cmd["tags"]; ok {
			t.Fatalf("tags must be omitted when nil, got %#v", cmd["tags"])
		}
	})

	t.Run("omitted when empty slice", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{Tags: []string{}}, nil)
		if _, ok := cmd["tags"]; ok {
			t.Fatalf("tags must be omitted when empty, got %#v", cmd["tags"])
		}
	})

	t.Run("sends deduplicated tags unaffected by caller mutations", func(t *testing.T) {
		input := []string{"gpu:h100", "region:eu", "gpu:h100"}
		cmd := capturePullB(t, WorkerOptions{Tags: input}, func(w *Worker) {
			input[0] = "tampered-input"
			if got := w.Tags(); len(got) > 0 {
				got[1] = "tampered-getter"
			}
		})
		got := parseJobTags(cmd["tags"])
		want := []string{"gpu:h100", "region:eu"}
		if !slices.Equal(got, want) {
			t.Fatalf("wire tags = %#v, want %#v", got, want)
		}
	})

	t.Run("composes tags with minWaitMs minWaiting and group", func(t *testing.T) {
		cmd := capturePullB(t, WorkerOptions{
			Tags:       []string{"gpu:h100", "region:eu"},
			MinWaitMs:  250,
			MinWaiting: 4,
			Group:      &GroupPullOptions{Concurrency: 2},
		}, nil)
		if !slices.Equal(parseJobTags(cmd["tags"]), []string{"gpu:h100", "region:eu"}) {
			t.Fatalf("wire tags = %#v, want [gpu:h100 region:eu]", cmd["tags"])
		}
		if asInt(cmd["minWaitMs"]) != 250 || asInt(cmd["minWaiting"]) != 4 {
			t.Fatalf("predicates = (%v, %v), want (250, 4)", cmd["minWaitMs"], cmd["minWaiting"])
		}
		if asInt(asMap(cmd["group"])["concurrency"]) != 2 {
			t.Fatalf("group = %#v, want concurrency 2", cmd["group"])
		}
	})
}

func TestJobTagsAccessor(t *testing.T) {
	var nilJob *Job
	if got := nilJob.Tags(); got != nil {
		t.Fatalf("(*Job)(nil).Tags() = %#v, want nil", got)
	}
	if got := (&Job{}).Tags(); got != nil {
		t.Fatalf("empty Job.Tags() = %#v, want nil", got)
	}
	if got := (&Job{Raw: map[string]any{"tags": []any{}}}).Tags(); got != nil {
		t.Fatalf("empty []any tags = %#v, want nil", got)
	}

	wireJob := &Job{Raw: map[string]any{"tags": []any{"gpu:h100", "region:eu"}}}
	if want := []string{"gpu:h100", "region:eu"}; !slices.Equal(wireJob.Tags(), want) {
		t.Fatalf("wire Job.Tags() = %#v, want %#v", wireJob.Tags(), want)
	}

	rawStrings := []string{"gpu:a100", "region:us"}
	localJob := &Job{Raw: map[string]any{"tags": rawStrings}}
	got := localJob.Tags()
	got[0] = "tampered"
	if !slices.Equal(localJob.Tags(), []string{"gpu:a100", "region:us"}) {
		t.Fatalf("mutating Job.Tags() mutated underlying raw slice: %#v", localJob.Tags())
	}
}

func TestWorkerPullTagsHeterogeneousRoutingE2E(t *testing.T) {
	queue := testQueue(t, "pull-tags-routing")

	h100Job, err := queue.Add("h100-eu", map[string]any{"gpu": "h100"}, JobOptions{
		"tags": []string{"gpu:h100", "region:eu", "model:llama3"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(h100Job.Tags(), []string{"gpu:h100", "region:eu", "model:llama3"}) {
		t.Fatalf("Add().Tags() = %#v, want [gpu:h100 region:eu model:llama3]", h100Job.Tags())
	}
	a100Job, err := queue.Add("a100-eu", map[string]any{"gpu": "a100"}, JobOptions{
		"tags": []string{"gpu:a100", "region:eu"},
	})
	if err != nil {
		t.Fatal(err)
	}
	plainJob, err := queue.Add("plain", map[string]any{"gpu": "any"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var h100Seen, a100Seen, plainSeen []string
	var h100JobTags []string

	h100Ready := make(chan struct{})
	h100Worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		mu.Lock()
		h100Seen = append(h100Seen, job.ID())
		h100JobTags = job.Tags()
		mu.Unlock()
		return "h100-done", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    300,
		Concurrency:      1,
		Tags:             []string{"gpu:h100", "region:eu", "gpu:h100"},
		DisableHeartbeat: true,
	})
	h100Worker.On("ready", func(...any) { close(h100Ready) })
	h100Done := runInBackground(h100Worker)
	t.Cleanup(func() {
		h100Worker.Stop()
		awaitClosed(t, h100Done, 10*time.Second, "h100 worker stop")
	})

	a100Ready := make(chan struct{})
	a100Worker := NewWorker(queue.Name, func(job *Job) (any, error) {
		mu.Lock()
		a100Seen = append(a100Seen, job.ID())
		mu.Unlock()
		return "a100-done", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    300,
		Concurrency:      1,
		Tags:             []string{"gpu:a100"},
		DisableHeartbeat: true,
	})
	a100Worker.On("ready", func(...any) { close(a100Ready) })
	a100Done := runInBackground(a100Worker)
	t.Cleanup(func() {
		a100Worker.Stop()
		awaitClosed(t, a100Done, 10*time.Second, "a100 worker stop")
	})

	awaitClosed(t, h100Ready, 10*time.Second, "h100 worker ready")
	awaitClosed(t, a100Ready, 10*time.Second, "a100 worker ready")

	if !waitUntil(t, 10*time.Second, func() bool {
		s1, _ := queue.GetState(h100Job.ID())
		s2, _ := queue.GetState(a100Job.ID())
		return s1 == "completed" && s2 == "completed"
	}) {
		t.Fatal("tagged workers did not complete their matching jobs")
	}

	// Give both tagged workers another poll window to prove they never touch the untagged job.
	time.Sleep(250 * time.Millisecond)
	plainState, err := queue.GetState(plainJob.ID())
	if err != nil {
		t.Fatal(err)
	}
	if plainState != "waiting" {
		t.Fatalf("untagged job state = %q while only tagged workers ran, want waiting", plainState)
	}

	h100Worker.Close()
	a100Worker.Close()
	awaitClosed(t, h100Done, 10*time.Second, "h100 worker close")
	awaitClosed(t, a100Done, 10*time.Second, "a100 worker close")

	mu.Lock()
	if !slices.Equal(h100Seen, []string{h100Job.ID()}) {
		t.Fatalf("h100 worker claimed %v, want [%s]", h100Seen, h100Job.ID())
	}
	if !slices.Equal(h100JobTags, []string{"gpu:h100", "region:eu", "model:llama3"}) {
		t.Fatalf("pulled job.Tags() = %v, want [gpu:h100 region:eu model:llama3]", h100JobTags)
	}
	if !slices.Equal(a100Seen, []string{a100Job.ID()}) {
		t.Fatalf("a100 worker claimed %v, want [%s]", a100Seen, a100Job.ID())
	}
	mu.Unlock()

	// Unfiltered catch-all worker drains the remaining untagged job.
	catchAll := NewWorker(queue.Name, func(job *Job) (any, error) {
		mu.Lock()
		plainSeen = append(plainSeen, job.ID())
		mu.Unlock()
		return "plain-done", nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    300,
		Concurrency:      1,
		DisableHeartbeat: true,
	})
	startWorker(t, catchAll)

	if !waitUntil(t, 10*time.Second, func() bool {
		s, _ := queue.GetState(plainJob.ID())
		return s == "completed"
	}) {
		t.Fatal("unfiltered catch-all worker did not complete untagged job")
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(plainSeen, []string{plainJob.ID()}) {
		t.Fatalf("catch-all worker claimed %v, want [%s]", plainSeen, plainJob.ID())
	}
}

func TestWorkerPullTagsComposedWithMinWaitingE2E(t *testing.T) {
	queue := testQueue(t, "pull-tags-minwaiting")

	var claimed atomic.Int64
	ready := make(chan struct{})
	euOverflow := NewWorker(queue.Name, func(job *Job) (any, error) {
		claimed.Add(1)
		return job.ID(), nil
	}, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    300,
		Concurrency:      1,
		BatchSize:        1,
		Tags:             []string{"region:eu"},
		MinWaiting:       2,
		DisableHeartbeat: true,
	})
	euOverflow.On("ready", func(...any) { close(ready) })
	startWorker(t, euOverflow)
	awaitClosed(t, ready, 10*time.Second, "eu overflow worker ready")

	// 1 EU job + 3 US jobs must NOT satisfy region:eu + MinWaiting=2.
	if _, err := queue.Add("eu-1", nil, JobOptions{"tags": []string{"region:eu"}}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := queue.Add("us", map[string]any{"i": i}, JobOptions{"tags": []string{"region:us"}}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(250 * time.Millisecond)
	if claimed.Load() != 0 {
		t.Fatalf("eu overflow worker claimed %d jobs with only 1 EU + 3 US jobs, want 0", claimed.Load())
	}

	// Adding a 2nd EU job satisfies region:eu + MinWaiting=2 and claims exactly 1 (BatchSize=1).
	if _, err := queue.Add("eu-2", nil, JobOptions{"tags": []string{"region:eu"}}); err != nil {
		t.Fatal(err)
	}
	if !waitUntil(t, 10*time.Second, func() bool { return claimed.Load() >= 1 }) {
		t.Fatal("eu overflow worker never claimed once 2nd EU job arrived")
	}
	time.Sleep(200 * time.Millisecond)
	if claimed.Load() != 1 {
		t.Fatalf("eu overflow worker claimed %d jobs after EU backlog dropped to 1, want 1", claimed.Load())
	}
}

func TestWorkerPullTagsBoundaryAcceptedByBrokerE2E(t *testing.T) {
	queue := testQueue(t, "pull-tags-boundary")

	tags := make([]string, 64)
	tags[0] = strings.Repeat("a", 256)
	tags[1] = strings.Repeat("🚀", 128) // 256 UTF-16 code units
	for i := 2; i < 64; i++ {
		tags[i] = fmt.Sprintf("cap:%02d", i)
	}

	w := NewWorker(queue.Name, func(*Job) (any, error) { return nil, nil }, WorkerOptions{
		Port:             shared.port,
		PollTimeoutMs:    -1,
		Tags:             tags,
		DisableHeartbeat: true,
	})
	defer w.Close()

	if err := w.pollOnce(); err != nil {
		t.Fatalf("broker rejected valid 64-tag / 256-unit PULLB: %v", err)
	}
}
