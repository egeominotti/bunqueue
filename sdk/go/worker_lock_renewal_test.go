package bunqueue

import (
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

func pullActiveLease(t *testing.T, q *Queue, name string) (string, string) {
	t.Helper()
	if _, err := q.Add(name, nil, nil); err != nil {
		t.Fatal(err)
	}
	pulled, err := q.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": q.Name, "owner": "lock-renewal-test", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	return asString(asMap(pulled["job"])["id"]), asString(pulled["token"])
}

func stripStaleFromResponse(resp map[string]any) proxyAction {
	data, ok := resp["data"].(map[string]any)
	if !ok {
		return proxyAction{kind: proxyForward}
	}
	if _, hasStale := data["stale"]; !hasStale {
		return proxyAction{kind: proxyForward}
	}
	newData := make(map[string]any, len(data))
	for k, v := range data {
		if k != "stale" {
			newData[k] = v
		}
	}
	newResp := make(map[string]any, len(resp))
	for k, v := range resp {
		newResp[k] = v
	}
	newResp["data"] = newData
	return proxyAction{kind: proxyReply, reply: newResp}
}

func TestWorkerLockRenewalFailedOnceAndLegacyFallback(t *testing.T) {
	q := testQueue(t, "q-223")
	j1, t1 := pullActiveLease(t, q, "j1")
	j2, _ := pullActiveLease(t, q, "j2")

	var srvMu sync.Mutex
	mode := "explicit"

	proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		srvMu.Lock()
		m := mode
		srvMu.Unlock()
		if m == "legacy" {
			return stripStaleFromResponse(resp)
		}
		return proxyAction{kind: proxyForward}
	})

	w := NewWorker(q.Name, func(j *Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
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
	w.active[1] = activeDelivery{jobID: j1, token: t1}
	w.active[2] = activeDelivery{jobID: j2, token: "stale-tok-2"}
	w.mu.Unlock()

	w.sendHeartbeat()
	w.sendHeartbeat() // j2 already marked lockLost -> must NOT re-emit

	evMu.Lock()
	if len(failed) != 1 || len(failed[0]) != 1 || failed[0][0] != j2 {
		t.Fatalf("expected exactly one lockRenewalFailed [%s], got %v", j2, failed)
	}
	if len(renewed) != 2 {
		t.Fatalf("expected 2 locksRenewed events for %s, got %v", j1, renewed)
	}
	evMu.Unlock()

	// Legacy broker fallback (omits stale when count < len): real JobHeartbeatB
	// has stale stripped by proxy, so worker falls back to real JobHeartbeat per job.
	j3, t3 := pullActiveLease(t, q, "j3")
	j4, _ := pullActiveLease(t, q, "j4")
	srvMu.Lock()
	mode = "legacy"
	srvMu.Unlock()
	w.mu.Lock()
	delete(w.active, 1)
	delete(w.active, 2)
	w.active[3] = activeDelivery{jobID: j3, token: t3}
	w.active[4] = activeDelivery{jobID: j4, token: "stale-tok-4"}
	w.mu.Unlock()

	w.sendHeartbeat()
	evMu.Lock()
	if len(failed) != 2 || len(failed[1]) != 1 || failed[1][0] != j4 {
		t.Fatalf("expected legacy fallback lockRenewalFailed [%s], got %v", j4, failed)
	}
	evMu.Unlock()
}

func TestWorkerRedeliverySameJobIDAndTransientProbeAndClosingOnce(t *testing.T) {
	q := testQueue(t, "q-223-dup")
	jDup, tokOld := pullActiveLease(t, q, "j-dup")
	if err := q.MoveToWait(jDup, tokOld); err != nil {
		t.Fatal(err)
	}
	pulledAgain, err := q.Connection.Call(map[string]any{
		"cmd": "PULL", "queue": q.Name, "owner": "lock-renewal-test-2", "timeout": 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	tokNew := asString(pulledAgain["token"])
	if asString(asMap(pulledAgain["job"])["id"]) != jDup || tokNew == "" || tokNew == tokOld {
		t.Fatalf("expected redelivery of %s with fresh token, got id=%q tokOld=%q tokNew=%q",
			jDup, asString(asMap(pulledAgain["job"])["id"]), tokOld, tokNew)
	}

	var srvMu sync.Mutex
	mode := "dup"

	proxy := startRealTCPProxy(t, shared.port, func(cmd string, req map[string]any) proxyAction {
		srvMu.Lock()
		m := mode
		srvMu.Unlock()
		if m == "probe-err" && cmd == "JobHeartbeat" {
			return proxyAction{kind: proxyReply, reply: map[string]any{"ok": false, "error": "Internal server error"}}
		}
		return proxyAction{kind: proxyForward}
	}, func(resp map[string]any) proxyAction {
		srvMu.Lock()
		m := mode
		srvMu.Unlock()
		if m == "probe-err" {
			return stripStaleFromResponse(resp)
		}
		return proxyAction{kind: proxyForward}
	})

	w := NewWorker(q.Name, func(j *Job) (any, error) { return "ok", nil }, WorkerOptions{
		Host:             "127.0.0.1",
		Port:             proxy.port,
		DisableHeartbeat: true,
	})
	defer w.Close()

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
	w.active[10] = activeDelivery{jobID: jDup, token: tokOld}
	w.active[11] = activeDelivery{jobID: jDup, token: tokNew}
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
	if len(failed) != 1 || len(failed[0]) != 1 || failed[0][0] != jDup {
		t.Fatalf("expected 1 lockRenewalFailed [%s], got %v", jDup, failed)
	}
	if len(renewed) != 1 {
		t.Fatalf("expected 1 locksRenewed for healthy redelivery, got %v", renewed)
	}
	evMu.Unlock()

	// 2. Transient CommandError during legacy fallback probe must NOT mark lockLost
	jp1, tp1 := pullActiveLease(t, q, "j-p1")
	jp2, _ := pullActiveLease(t, q, "j-p2")
	srvMu.Lock()
	mode = "probe-err"
	srvMu.Unlock()
	w.mu.Lock()
	delete(w.active, 10)
	delete(w.active, 11)
	w.active[20] = activeDelivery{jobID: jp1, token: tp1}
	w.active[21] = activeDelivery{jobID: jp2, token: "stale-tp2"}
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
