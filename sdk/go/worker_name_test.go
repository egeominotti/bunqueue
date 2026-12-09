package bunqueue

import (
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf16"
)

func TestJobProcessedBy(t *testing.T) {
	var nilJob *Job
	if got := nilJob.ProcessedBy(); got != "" {
		t.Fatalf("(*Job)(nil).ProcessedBy() = %q, want empty", got)
	}
	if got := (&Job{}).ProcessedBy(); got != "" {
		t.Fatalf("empty Job.ProcessedBy() = %q, want empty", got)
	}
	if got := (&Job{Raw: map[string]any{}}).ProcessedBy(); got != "" {
		t.Fatalf("missing processedBy = %q, want empty", got)
	}
	if got := (&Job{Raw: map[string]any{"processedBy": nil}}).ProcessedBy(); got != "" {
		t.Fatalf("nil processedBy = %q, want empty", got)
	}
	if got := (&Job{Raw: map[string]any{"processedBy": 42}}).ProcessedBy(); got != "" {
		t.Fatalf("non-string processedBy = %q, want empty", got)
	}
	if got := (&Job{Raw: map[string]any{"processedBy": "email-worker-1"}}).ProcessedBy(); got != "email-worker-1" {
		t.Fatalf("Job.ProcessedBy() = %q, want %q", got, "email-worker-1")
	}
}

func TestNormalizeWorkerName(t *testing.T) {
	ascii256 := strings.Repeat("a", 256)
	bmp256 := strings.Repeat("é", 256)
	emoji256 := strings.Repeat("🚀", 128) // 128 surrogate pairs = 256 UTF-16 code units

	validCases := []struct {
		name string
		raw  string
		want string
	}{
		{"empty unset", "", ""},
		{"simple name", "billing-worker-1", "billing-worker-1"},
		{"trimmed surrounding whitespace", "  \t email-worker-1 \n ", "email-worker-1"},
		{"internal spaces preserved", "  worker pool 1  ", "worker pool 1"},
		{"exact 256 ascii", ascii256, ascii256},
		{"exact 256 bmp", bmp256, bmp256},
		{"exact 256 utf16 surrogate pairs", emoji256, emoji256},
		{"exact 256 after trim", "   " + ascii256 + "   ", ascii256},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeWorkerName(tc.raw)
			if err != nil {
				t.Fatalf("normalizeWorkerName(%q) returned unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeWorkerName(%q) = %q, want %q", tc.raw, got, tc.want)
			}
			if got != "" {
				if utf16Units := len(utf16.Encode([]rune(got))); utf16Units != utf16Len(got) || utf16Units > 256 {
					t.Fatalf("UTF-16 unit length mismatch: encode=%d utf16Len=%d", utf16Units, utf16Len(got))
				}
			}
		})
	}

	const wantErr = "bunqueue: worker name must be a non-empty string (max 256 chars)"
	invalidCases := []struct {
		name string
		raw  string
	}{
		{"single space", " "},
		{"spaces and tabs", " \t\n\r "},
		{"nul only", "\x00"},
		{"embedded nul", "worker\x001"},
		{"trimmed with nul", "  worker\x001  "},
		{"257 ascii", strings.Repeat("a", 257)},
		{"257 bmp", strings.Repeat("é", 257)},
		{"129 emoji (258 utf16 units)", strings.Repeat("🚀", 129)},
		{"ascii plus 128 emoji (257 utf16 units)", "a" + strings.Repeat("🚀", 128)},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeWorkerName(tc.raw)
			if err == nil || err.Error() != wantErr {
				t.Fatalf("normalizeWorkerName(%q) error = %v, want %q", tc.raw, err, wantErr)
			}
			if got != "" {
				t.Fatalf("normalizeWorkerName(%q) returned non-empty %q on error", tc.raw, got)
			}
		})
	}
}

func TestWorkerNameAccessorAndValidationRejectsBeforeTransport(t *testing.T) {
	t.Run("nil receiver returns empty", func(t *testing.T) {
		var w *Worker
		if got := w.Name(); got != "" {
			t.Fatalf("(*Worker)(nil).Name() = %q, want empty", got)
		}
	})

	t.Run("unnamed falls back to WorkerID", func(t *testing.T) {
		w := NewWorker("name-default", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host: "127.0.0.1", Port: 1, DisableHeartbeat: true,
		})
		if w.nameErr != nil {
			t.Fatalf("unexpected nameErr: %v", w.nameErr)
		}
		if w.customName != "" {
			t.Fatalf("customName = %q, want empty", w.customName)
		}
		if w.Name() == "" || w.Name() != w.WorkerID {
			t.Fatalf("Name() = %q, want WorkerID %q", w.Name(), w.WorkerID)
		}
	})

	t.Run("trimmed custom name exposed by Name()", func(t *testing.T) {
		w := NewWorker("name-custom", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
			Host: "127.0.0.1", Port: 1, Name: "  email-worker-1  ", DisableHeartbeat: true,
		})
		if w.nameErr != nil {
			t.Fatalf("unexpected nameErr: %v", w.nameErr)
		}
		if w.Name() != "email-worker-1" {
			t.Fatalf("Name() = %q, want %q", w.Name(), "email-worker-1")
		}
		if w.customName != "email-worker-1" {
			t.Fatalf("customName = %q, want %q", w.customName, "email-worker-1")
		}
	})

	invalidNames := []string{
		"   ",
		"\t\n",
		"bad\x00name",
		strings.Repeat("a", 257),
		strings.Repeat("🚀", 129),
	}
	const wantErr = "bunqueue: worker name must be a non-empty string (max 256 chars)"
	for _, raw := range invalidNames {
		t.Run("rejects invalid before transport", func(t *testing.T) {
			var frames atomic.Int64
			broker := startFakeBroker(t, func(_ int64, _ map[string]any, _ net.Conn) (map[string]any, bool) {
				frames.Add(1)
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			})

			w := NewWorker("name-invalid", func(*Job) (any, error) { return nil, nil }, WorkerOptions{
				Host:             "127.0.0.1",
				Port:             broker.port,
				PollTimeoutMs:    -1,
				Name:             raw,
				DisableHeartbeat: true,
			})
			defer w.Close()

			if err := w.Run(); err == nil || err.Error() != wantErr {
				t.Fatalf("Run() error = %v, want %q", err, wantErr)
			}
			if err := w.pollOnce(); err == nil || err.Error() != wantErr {
				t.Fatalf("pollOnce() error = %v, want %q", err, wantErr)
			}
			if frames.Load() != 0 {
				t.Fatalf("invalid worker name sent %d wire frames before rejecting, want 0", frames.Load())
			}
		})
	}
}

func TestWorkerNameWireEncodingAndProcessedByDelivery(t *testing.T) {
	captureCommands := func(t *testing.T, opts WorkerOptions) (regCmd, pullCmd map[string]any, worker *Worker) {
		t.Helper()
		var mu sync.Mutex
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "RegisterWorker":
				mu.Lock()
				if regCmd == nil {
					regCmd = cmd
				}
				mu.Unlock()
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			case "PULLB":
				mu.Lock()
				if pullCmd == nil {
					pullCmd = cmd
				}
				mu.Unlock()
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			default:
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			}
		})

		opts.Host = "127.0.0.1"
		opts.Port = broker.port
		opts.PollTimeoutMs = -1
		opts.DisableHeartbeat = true

		w := NewWorker("worker-name-wire", func(*Job) (any, error) { return nil, nil }, opts)
		t.Cleanup(w.Close)
		if err := w.pollOnce(); err != nil {
			t.Fatalf("pollOnce failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if pullCmd == nil {
			t.Fatal("fake broker did not receive PULLB")
		}
		if regCmd == nil {
			t.Fatal("fake broker did not receive RegisterWorker")
		}
		return regCmd, pullCmd, w
	}

	t.Run("omits workerName on PULLB when unnamed", func(t *testing.T) {
		regCmd, pullCmd, w := captureCommands(t, WorkerOptions{})
		if _, present := pullCmd["workerName"]; present {
			t.Fatalf("PULLB must omit workerName when unnamed, got %#v", pullCmd["workerName"])
		}
		if got := asString(pullCmd["owner"]); got != w.WorkerID {
			t.Fatalf("PULLB owner = %q, want %q", got, w.WorkerID)
		}
		if got := asString(regCmd["name"]); got != w.WorkerID {
			t.Fatalf("RegisterWorker name = %q, want %q", got, w.WorkerID)
		}
	})

	t.Run("sends trimmed workerName on PULLB and RegisterWorker when set", func(t *testing.T) {
		regCmd, pullCmd, w := captureCommands(t, WorkerOptions{
			Name:       "  billing-worker-7  ",
			Tags:       []string{"region:eu"},
			MinWaitMs:  100,
			MinWaiting: 2,
			Group:      &GroupPullOptions{Concurrency: 3},
		})
		if got := asString(pullCmd["workerName"]); got != "billing-worker-7" {
			t.Fatalf("PULLB workerName = %q, want %q", got, "billing-worker-7")
		}
		if got := asString(pullCmd["owner"]); got != w.WorkerID {
			t.Fatalf("PULLB owner = %q, want %q", got, w.WorkerID)
		}
		if got := asString(regCmd["name"]); got != "billing-worker-7" {
			t.Fatalf("RegisterWorker name = %q, want %q", got, "billing-worker-7")
		}
		if !slices.Equal(parseJobTags(pullCmd["tags"]), []string{"region:eu"}) {
			t.Fatalf("PULLB tags = %#v, want [region:eu]", pullCmd["tags"])
		}
		if asInt(pullCmd["minWaitMs"]) != 100 || asInt(pullCmd["minWaiting"]) != 2 {
			t.Fatalf("PULLB predicates = (%v, %v), want (100, 2)", pullCmd["minWaitMs"], pullCmd["minWaiting"])
		}
		if asInt(asMap(pullCmd["group"])["concurrency"]) != 3 {
			t.Fatalf("PULLB group = %#v, want concurrency 3", pullCmd["group"])
		}
	})

	t.Run("exposes processedBy from pulled job inside processor", func(t *testing.T) {
		var pulledOnce atomic.Bool
		acked := make(chan string, 1)
		broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
			switch asString(cmd["cmd"]) {
			case "PULLB":
				if pulledOnce.CompareAndSwap(false, true) {
					return map[string]any{
						"ok": true,
						"jobs": []any{
							map[string]any{
								"id":          "job-1",
								"name":        "send-email",
								"data":        map[string]any{"to": "a@b.test"},
								"processedBy": asString(cmd["workerName"]),
							},
						},
						"tokens": []any{"tok-1"},
					}, false
				}
				return map[string]any{"ok": true, "jobs": []any{}, "tokens": []any{}}, false
			case "ACK":
				acked <- asString(cmd["result"])
				return map[string]any{"ok": true, "data": map[string]any{"applied": true}}, false
			default:
				return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
			}
		})

		w := NewWorker("worker-name-delivery", func(job *Job) (any, error) {
			return job.ProcessedBy(), nil
		}, WorkerOptions{
			Host:             "127.0.0.1",
			Port:             broker.port,
			PollTimeoutMs:    -1,
			Name:             "  email-worker-42  ",
			DisableHeartbeat: true,
		})
		defer w.Close()

		if err := w.pollOnce(); err != nil {
			t.Fatalf("pollOnce failed: %v", err)
		}
		got := <-acked
		if got != "email-worker-42" {
			t.Fatalf("processor saw job.ProcessedBy() = %q, want %q", got, "email-worker-42")
		}
	})
}
