package bunqueue

import (
	"errors"
	"math"
	"os"
	"time"
)

// heartbeatPeriod converts a positive interval in seconds to a ticker period
// in [1ms, max time.Duration]. Below 1 ns the product truncates to 0, and
// beyond the int64 range the float conversion is implementation-defined
// (MinInt64 on amd64); time.NewTicker panics on both. float64(MaxInt64)
// rounds up to 2^63, so every product below it converts exactly.
func heartbeatPeriod(seconds float64) time.Duration {
	nanos := seconds * float64(time.Second)
	if nanos >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	if !(nanos >= float64(time.Millisecond)) {
		return time.Millisecond
	}
	return time.Duration(nanos)
}

func (w *Worker) startHeartbeat() {
	if w.heartbeatIntervalS <= 0 {
		return
	}
	w.mu.Lock()
	if w.stopped || w.hbStarted {
		w.mu.Unlock()
		return
	}
	w.stopHb = make(chan struct{})
	w.hbStarted = true
	w.heartbeatWG.Add(1)
	stop := w.stopHb
	w.mu.Unlock()
	ticker := time.NewTicker(heartbeatPeriod(w.heartbeatIntervalS))
	go func() {
		defer w.heartbeatWG.Done()
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				w.sendHeartbeat()
			}
		}
	}()
}

func (w *Worker) sendHeartbeat() {
	w.mu.Lock()
	ids := make([]any, 0, len(w.active))
	tokens := make([]any, 0, len(w.active))
	for _, entry := range w.active {
		ids = append(ids, entry.jobID)
		tokens = append(tokens, entry.token)
	}
	activeCount, processed, failed := len(w.active), w.processed, w.failed
	w.mu.Unlock()

	if !w.heartbeatConnection.IsConnected() ||
		w.heartbeatConnection.Generation() != w.registeredGenerationSnapshot() {
		if err := w.safeRegister(); err != nil {
			w.emit("error", err)
		}
	}
	if _, err := w.heartbeatConnection.Call(map[string]any{
		"cmd": "Heartbeat", "id": w.WorkerID,
		"activeJobs": activeCount, "processed": processed, "failed": failed,
	}); err != nil {
		w.emit("error", err)
	}
	// Always renew active job leases independently of worker-level Heartbeat outcome.
	if len(ids) > 0 {
		if _, err := w.heartbeatConnection.Call(map[string]any{
			"cmd": "JobHeartbeatB", "ids": ids, "tokens": tokens,
		}); err != nil {
			w.emit("error", err)
		}
	}
}

func (w *Worker) safeRegister() error {
	if w.isStopped() {
		return nil
	}
	wasConnected := w.heartbeatConnection.IsConnected()
	if err := w.heartbeatConnection.EnsureConnected(); err != nil {
		return err
	}
	hostname, _ := os.Hostname()
	command := map[string]any{
		"cmd": "RegisterWorker", "name": w.name, "queues": []string{w.Queue},
		"concurrency": w.concurrency, "workerId": w.WorkerID, "hostname": hostname,
		"pid": os.Getpid(), "startedAt": nowMs(),
	}
	if _, err := w.heartbeatConnection.Call(command); err != nil {
		var connErr *ConnectionError
		if wasConnected && errors.As(err, &connErr) {
			if _, retryErr := w.heartbeatConnection.Call(command); retryErr != nil {
				return retryErr
			}
		} else {
			return err
		}
	}
	generation := w.heartbeatConnection.Generation()
	w.mu.Lock()
	w.registeredGeneration = generation
	w.mu.Unlock()
	return nil
}
