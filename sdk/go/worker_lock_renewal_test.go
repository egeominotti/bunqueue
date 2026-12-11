package bunqueue

import (
	"net"
	"sync"
	"testing"
)

func TestParseBatchStaleIDs(t *testing.T) {
	stale, explicit := parseBatchStaleIDs(map[string]any{"data": map[string]any{"ok": true, "count": 2}}, 2)
	if !explicit || len(stale) != 0 {
		t.Fatalf("expected explicit empty stale, got stale=%v explicit=%v", stale, explicit)
	}
	stale, explicit = parseBatchStaleIDs(map[string]any{"data": map[string]any{"ok": true, "count": 1, "stale": []any{"j2"}}}, 2)
	if !explicit || len(stale) != 1 {
		t.Fatalf("expected explicit stale [j2], got stale=%v explicit=%v", stale, explicit)
	}
	if _, ok := stale["j2"]; !ok {
		t.Fatalf("expected j2 in stale set: %v", stale)
	}
	stale, explicit = parseBatchStaleIDs(map[string]any{"data": map[string]any{"ok": true, "count": 1}}, 2)
	if explicit || stale != nil {
		t.Fatalf("expected legacy fallback signal (explicit=false), got stale=%v explicit=%v", stale, explicit)
	}
}

func TestWorkerLockRenewalFailedOnceAndLegacyFallback(t *testing.T) {
	var srvMu sync.Mutex
	mode := "explicit"

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		srvMu.Lock()
		m := mode
		srvMu.Unlock()
		switch asString(cmd["cmd"]) {
		case "RegisterWorker", "Heartbeat":
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		case "JobHeartbeatB":
			if m == "explicit" {
				return map[string]any{"ok": true, "data": map[string]any{"ok": true, "count": 1, "stale": []any{"j2"}}}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true, "count": 1}}, false
		case "JobHeartbeat":
			if asString(cmd["id"]) == "j4" {
				return map[string]any{"ok": false, "error": "invalid token"}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		default:
			return map[string]any{"ok": true}, false
		}
	})
	defer broker.close()

	w := NewWorker("q-223", func(j *Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             broker.port,
		DisableHeartbeat: true,
	})
	defer w.Close()

	var evMu sync.Mutex
	var failed [][]string
	var renewed []map[string]any
	w.On("lockRenewalFailed", func(args ...any) {
		evMu.Lock()
		failed = append(failed, append([]string(nil), args[0].([]string)...))
		evMu.Unlock()
	})
	w.On("locksRenewed", func(args ...any) {
		evMu.Lock()
		renewed = append(renewed, args[0].(map[string]any))
		evMu.Unlock()
	})

	w.mu.Lock()
	w.active[1] = activeDelivery{jobID: "j1", token: "t1"}
	w.active[2] = activeDelivery{jobID: "j2", token: "t2"}
	w.mu.Unlock()

	w.sendHeartbeat()
	w.sendHeartbeat() // j2 already marked lockLost -> must NOT re-emit

	evMu.Lock()
	if len(failed) != 1 || len(failed[0]) != 1 || failed[0][0] != "j2" {
		t.Fatalf("expected exactly one lockRenewalFailed [j2], got %v", failed)
	}
	if len(renewed) != 2 {
		t.Fatalf("expected 2 locksRenewed events for j1, got %v", renewed)
	}
	evMu.Unlock()

	// Legacy broker fallback (omits stale when count < len)
	srvMu.Lock()
	mode = "legacy"
	srvMu.Unlock()
	w.mu.Lock()
	delete(w.active, 1)
	delete(w.active, 2)
	w.active[3] = activeDelivery{jobID: "j3", token: "t3"}
	w.active[4] = activeDelivery{jobID: "j4", token: "t4"}
	w.mu.Unlock()

	w.sendHeartbeat()
	evMu.Lock()
	if len(failed) != 2 || len(failed[1]) != 1 || failed[1][0] != "j4" {
		t.Fatalf("expected legacy fallback lockRenewalFailed [j4], got %v", failed)
	}
	evMu.Unlock()
}

func TestWorkerRedeliverySameJobIDAndTransientProbeAndClosingOnce(t *testing.T) {
	var srvMu sync.Mutex
	mode := "dup"

	broker := startFakeBroker(t, func(_ int64, cmd map[string]any, _ net.Conn) (map[string]any, bool) {
		srvMu.Lock()
		m := mode
		srvMu.Unlock()
		switch asString(cmd["cmd"]) {
		case "RegisterWorker", "Heartbeat":
			return map[string]any{"ok": true, "data": map[string]any{"ok": true}}, false
		case "JobHeartbeatB":
			if m == "dup" {
				ids, _ := cmd["ids"].([]any)
				toks, _ := cmd["tokens"].([]any)
				var stale []any
				for i, rawID := range ids {
					if i < len(toks) && asString(toks[i]) == "tok-old" {
						stale = append(stale, asString(rawID))
					}
				}
				data := map[string]any{"ok": true, "count": len(ids) - len(stale)}
				if len(stale) > 0 {
					data["stale"] = stale
				}
				return map[string]any{"ok": true, "data": data}, false
			}
			return map[string]any{"ok": true, "data": map[string]any{"ok": true, "count": 1}}, false
		case "JobHeartbeat":
			return map[string]any{"ok": false, "error": "Internal server error"}, false
		default:
			return map[string]any{"ok": true}, false
		}
	})
	defer broker.close()

	w := NewWorker("q-223-dup", func(j *Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             broker.port,
		DisableHeartbeat: true,
	})

	var evMu sync.Mutex
	var failed [][]string
	var renewed []map[string]any
	var errs []error
	closingCount := 0
	w.On("lockRenewalFailed", func(args ...any) {
		evMu.Lock()
		failed = append(failed, append([]string(nil), args[0].([]string)...))
		evMu.Unlock()
	})
	w.On("locksRenewed", func(args ...any) {
		evMu.Lock()
		renewed = append(renewed, args[0].(map[string]any))
		evMu.Unlock()
	})
	w.On("error", func(args ...any) {
		evMu.Lock()
		if e, ok := args[0].(error); ok {
			errs = append(errs, e)
		}
		evMu.Unlock()
	})
	w.On("closing", func(_ ...any) {
		evMu.Lock()
		closingCount++
		evMu.Unlock()
	})

	// 1. Same-jobId redelivery in one tick: only old delivery marked lost, new delivery stays healthy
	w.mu.Lock()
	w.active[10] = activeDelivery{jobID: "j-dup", token: "tok-old"}
	w.active[11] = activeDelivery{jobID: "j-dup", token: "tok-new"}
	w.mu.Unlock()

	w.sendHeartbeat()

	w.mu.Lock()
	oldLost := w.active[10].lockLost
	newLost := w.active[11].lockLost
	w.mu.Unlock()
	if !oldLost || newLost {
		t.Fatalf("expected oldLost=true and newLost=false, got oldLost=%v newLost=%v", oldLost, newLost)
	}
	evMu.Lock()
	if len(failed) != 1 || len(failed[0]) != 1 || failed[0][0] != "j-dup" {
		t.Fatalf("expected 1 lockRenewalFailed [j-dup], got %v", failed)
	}
	if len(renewed) != 1 {
		t.Fatalf("expected 1 locksRenewed for healthy redelivery, got %v", renewed)
	}
	evMu.Unlock()

	// 2. Transient CommandError during legacy fallback probe must NOT mark lockLost
	srvMu.Lock()
	mode = "probe-err"
	srvMu.Unlock()
	w.mu.Lock()
	delete(w.active, 10)
	delete(w.active, 11)
	w.active[20] = activeDelivery{jobID: "j-p1", token: "tp1"}
	w.active[21] = activeDelivery{jobID: "j-p2", token: "tp2"}
	w.mu.Unlock()

	w.sendHeartbeat()
	w.mu.Lock()
	p1Lost := w.active[20].lockLost
	p2Lost := w.active[21].lockLost
	w.mu.Unlock()
	if p1Lost || p2Lost {
		t.Fatalf("expected transient probe error not to mark lockLost, got p1=%v p2=%v", p1Lost, p2Lost)
	}
	evMu.Lock()
	if len(failed) != 1 || len(errs) == 0 {
		t.Fatalf("expected no extra lockRenewalFailed and >=1 error, got failed=%v errs=%v", failed, errs)
	}
	evMu.Unlock()

	// 3. Stop() followed by concurrent Close() calls must emit closing exactly once
	w.Stop()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.Close()
		}()
	}
	wg.Wait()
	evMu.Lock()
	if closingCount != 1 {
		t.Fatalf("expected closing to fire exactly once across Stop()+concurrent Close(), got %d", closingCount)
	}
	evMu.Unlock()
}
