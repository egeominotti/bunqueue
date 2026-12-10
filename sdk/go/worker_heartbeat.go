package bunqueue

import (
	"errors"
	"math"
	"os"
	"strings"
	"time"
)

const (
	maxBatchCommandItems   = 10_000
	heartbeatShutdownGrace = 50 * time.Millisecond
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
				w.sendHeartbeat(stop)
			}
		}
	}()
}

func (w *Worker) stopHeartbeat() {
	w.mu.Lock()
	if w.hbStarted {
		close(w.stopHb)
		w.hbStarted = false
	}
	w.mu.Unlock()

	done := make(chan struct{})
	go func() {
		w.heartbeatWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(heartbeatShutdownGrace):
		w.hbStopOnce.Do(func() {
			if w.hbStopCh != nil {
				close(w.hbStopCh)
			}
		})
		w.heartbeatConnection.interrupt()
		<-done
	}
}

func (w *Worker) sendHeartbeat(stopCh ...<-chan struct{}) {
	var stop <-chan struct{}
	if len(stopCh) > 0 {
		stop = stopCh[0]
	}
	stopped := func() bool {
		return isChanClosed(stop) || isChanClosed(w.hbStopCh) || w.isIdleStopped()
	}
	if stopped() {
		return
	}
	w.mu.Lock()
	ids := make([]any, 0, len(w.active))
	tokens := make([]any, 0, len(w.active))
	for _, entry := range w.active {
		if entry.transitioned {
			continue
		}
		ids = append(ids, entry.jobID)
		tokens = append(tokens, entry.token)
	}
	activeCount, processed, failed := len(ids), w.processed, w.failed
	w.mu.Unlock()

	if !w.heartbeatConnection.IsConnected() ||
		w.heartbeatConnection.Generation() != w.registeredGenerationSnapshot() {
		if err := w.safeRegister(w.hbStopCh); err != nil {
			if !stopped() {
				w.emit("error", err)
			}
			if stopped() || isConnectionOrTimeoutError(err) {
				return
			}
		}
	}
	if stopped() {
		return
	}
	if _, _, err := w.heartbeatConnection.callTimeoutWithGen(map[string]any{
		"cmd": "Heartbeat", "id": w.WorkerID,
		"activeJobs": activeCount, "processed": processed, "failed": failed,
	}, 0, w.hbStopCh); err != nil {
		if stopped() {
			return
		}
		if isWorkerNotFoundError(err) {
			w.invalidateRegistration()
			if regErr := w.safeRegister(w.hbStopCh); regErr != nil {
				if !stopped() {
					w.emit("error", regErr)
				}
				if stopped() || isConnectionOrTimeoutError(regErr) {
					return
				}
			}
		} else {
			w.emit("error", err)
			var timeoutErr *CommandTimeoutError
			if errors.As(err, &timeoutErr) {
				return
			}
		}
	}
	// Always renew active job leases independently of worker-level Heartbeat outcome,
	// chunked to stay within the broker's batch command limit.
	for start := 0; start < len(ids); start += maxBatchCommandItems {
		if stopped() {
			return
		}
		end := min(start+maxBatchCommandItems, len(ids))
		if _, _, err := w.heartbeatConnection.callTimeoutWithGen(map[string]any{
			"cmd": "JobHeartbeatB", "ids": ids[start:end], "tokens": tokens[start:end],
		}, 0, w.hbStopCh); err != nil {
			if !stopped() {
				w.emit("error", err)
			}
			if stopped() || isConnectionOrTimeoutError(err) {
				return
			}
		}
	}
}

func (w *Worker) safeRegister(stopCh <-chan struct{}) error {
	if isChanClosed(stopCh) || w.isIdleStopped() {
		return nil
	}
	w.registerMu.Lock()
	defer w.registerMu.Unlock()
	if isChanClosed(stopCh) || w.isIdleStopped() {
		return nil
	}
	if w.heartbeatConnection.IsConnected() &&
		w.heartbeatConnection.Generation() == w.registeredGenerationSnapshot() {
		return nil
	}
	wasConnected := w.heartbeatConnection.IsConnected()
	hostname, _ := os.Hostname()
	command := map[string]any{
		"cmd": "RegisterWorker", "name": w.name, "queues": []string{w.Queue},
		"concurrency": w.concurrency, "workerId": w.WorkerID, "hostname": hostname,
		"pid": os.Getpid(), "startedAt": nowMs(),
	}
	_, gen, err := w.heartbeatConnection.callTimeoutWithGen(command, 0, stopCh)
	if err != nil {
		var connErr *ConnectionError
		if wasConnected && !isChanClosed(stopCh) && !w.isIdleStopped() && errors.As(err, &connErr) {
			_, gen, err = w.heartbeatConnection.callTimeoutWithGen(command, 0, stopCh)
		}
		if err != nil {
			return err
		}
	}
	w.mu.Lock()
	if w.heartbeatConnection.IsConnected() && w.heartbeatConnection.Generation() == gen {
		w.registeredGeneration = gen
	}
	w.mu.Unlock()
	return nil
}

func (w *Worker) invalidateRegistration() {
	w.mu.Lock()
	w.registeredGeneration = -1
	w.mu.Unlock()
}

func (w *Worker) watchIdleHeartbeatInterrupt(stopHb <-chan struct{}) {
	defer w.heartbeatWG.Done()
	for {
		if !w.isIdleStopped() {
			select {
			case <-stopHb:
				return
			case <-w.activeChanged:
				continue
			}
		}
		timer := time.NewTimer(heartbeatShutdownGrace)
		select {
		case <-stopHb:
			timer.Stop()
			return
		case <-w.activeChanged:
			timer.Stop()
			continue
		case <-timer.C:
			if w.isIdleStopped() {
				w.heartbeatConnection.interrupt()
			}
		}
	}
}

func (w *Worker) hasActiveLeasesLocked() bool {
	for _, entry := range w.active {
		if !entry.transitioned {
			return true
		}
	}
	return false
}

func (w *Worker) isIdleStopped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stopped && !w.hasActiveLeasesLocked()
}

func signalChan(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (w *Worker) notifyActiveChanged() {
	signalChan(w.activeChanged)
	signalChan(w.slotChanged)
}

func isWorkerNotFoundError(err error) bool {
	var cmdErr *CommandError
	if !errors.As(err, &cmdErr) {
		return false
	}
	return strings.Contains(strings.ToLower(cmdErr.Message), "worker not found")
}

func isConnectionOrTimeoutError(err error) bool {
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return true
	}
	var timeoutErr *CommandTimeoutError
	return errors.As(err, &timeoutErr)
}
