package bunqueue

import (
	"fmt"
	"runtime/debug"
	"strings"
	"time"
)

const (
	workerMaxStackLines = 10 // server persists the FIRST stackTraceLimit lines (default 10)
	// Pauses after a pull that returned no jobs, mirroring the main client's
	// rule in src/client/worker/runtime/polling.ts
	// (`pollTimeout > 0 ? 10 : drainDelay`, drainDelay default 50):
	//   - emptyPollDelay after a non-blocking pull (poll timeout 0), which the
	//     broker answers at once, so the loop would otherwise re-poll with zero delay;
	//   - emptyLongPollDelay after a long poll, so a 1 ms poll timeout cannot
	//     re-poll an empty queue hundreds of times per second.
	emptyPollDelay     = 50 * time.Millisecond
	emptyLongPollDelay = 10 * time.Millisecond
)

func (w *Worker) runJob(deliveryID uint64, wire *wireJob, token string) {
	job := newWireJob(wire, w.commandConnection, token)
	job.onTransition = func() {
		w.markDeliveryTransitioned(deliveryID)
	}
	var released bool
	release := func() {
		if !released {
			released = true
			<-w.slots
			w.finishJob(deliveryID, job.ID(), token)
		}
	}
	defer w.inFlight.Done()
	defer release()

	w.emit("active", job)
	result, procErr := w.invokeProcessor(job)
	if job.isExternallyTransitioned() {
		release()
		return
	}
	if procErr != nil {
		w.failJob(deliveryID, job, token, procErr, nil, release)
		return
	}
	// Decouple ACK RTT from processor concurrency: release the semaphore slot
	// BEFORE acquiring w.mu to mark slotReleased and enqueue the async ACK.
	released = true
	<-w.slots
	w.enqueueAck(deliveryID, job, result, token)
}

func (w *Worker) invokeProcessor(job *Job) (result any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recErr, ok := recovered.(error); ok {
				var unrec *UnrecoverableError
				err = &panicError{
					message:       recErr.Error(),
					stack:         debug.Stack(),
					unrecoverable: asUnrecoverable(recErr, &unrec),
					cause:         recErr,
				}
				return
			}
			err = &panicError{message: fmt.Sprint(recovered), stack: debug.Stack()}
		}
	}()
	return w.processor(job)
}

type panicError struct {
	message       string
	stack         []byte
	unrecoverable bool
	cause         error
}

func (e *panicError) Error() string { return e.message }
func (e *panicError) Unwrap() error { return e.cause }

func (w *Worker) failJob(deliveryID uint64, job *Job, token string, procErr error, raw map[string]any, release func()) {
	w.retireAckAndCheckFlush(deliveryID)
	cap := job.stackTraceLimit()
	if cap <= 0 && raw != nil {
		cap = asInt(raw["stackTraceLimit"])
	}
	if cap <= 0 {
		cap = workerMaxStackLines
	}
	message := procErr.Error()
	stack := []string{errorTypeName(procErr) + ": " + message}
	var unrecoverable any
	if pErr, ok := procErr.(*panicError); ok {
		stack = append([]string{"panic: " + message}, strings.Split(strings.TrimSpace(string(pErr.stack)), "\n")...)
		if pErr.unrecoverable {
			unrecoverable = true
		}
	}
	var unrec *UnrecoverableError
	if asUnrecoverable(procErr, &unrec) {
		unrecoverable = true
	}
	if len(stack) > cap {
		stack = stack[:cap]
	}
	var retryDelay any
	if unrecoverable == nil && w.backoffStrategy != nil {
		attemptsMade := job.AttemptsMade() + 1
		maxAttempts := job.maxAttemptsOrDefault(3)
		if attemptsMade < maxAttempts {
			if backoffType, ok := job.customBackoffType(); ok {
				delay, strategyErr := evalBackoffStrategy(w.backoffStrategy, attemptsMade, backoffType, procErr, job)
				if strategyErr != nil {
					w.emit("error", strategyErr)
				} else if delay == -1 {
					unrecoverable = true
				} else {
					retryDelay = delay
				}
			}
		}
	}
	failCmd := compact(map[string]any{
		"cmd": "FAIL", "id": job.ID(), "token": nonEmpty(token), "error": message,
		"stack": stack, "unrecoverable": unrecoverable, "retryDelay": retryDelay,
	})
	if w.retention.removeOnFailWire != nil {
		failCmd["removeOnFail"] = w.retention.removeOnFailWire
	}
	response, err := w.callTerminalWithRetry(failCmd)
	release()
	if err != nil {
		w.emit("error", err)
		return
	}
	applied, outcomeErr := terminalOutcomeApplied(response)
	if outcomeErr != nil {
		w.emit("error", outcomeErr)
		return
	}
	if !applied {
		return
	}
	w.mu.Lock()
	w.failed++
	w.mu.Unlock()
	w.emit("failed", job, procErr)
}

func (w *Worker) markDeliveryTransitioned(deliveryID uint64) {
	w.mu.Lock()
	var shouldFlush bool
	var shouldInterruptPull bool
	if entry, ok := w.active[deliveryID]; ok {
		entry.transitioned = true
		w.active[deliveryID] = entry
		w.retireAckEligibilityLocked(deliveryID)
		w.notifyActiveChanged()
		shouldFlush = w.maybeTriggerAckFlushLocked()
		shouldInterruptPull = w.stopped && !w.hasActiveLeasesLocked()
	}
	w.mu.Unlock()
	if shouldInterruptPull {
		w.Connection.interrupt()
	}
	if shouldFlush {
		go w.runAckFlushLoop()
	}
}

func (w *Worker) finishJob(deliveryID uint64, _ string, _ string) {
	w.mu.Lock()
	w.retireAckEligibilityLocked(deliveryID)
	if entry, ok := w.active[deliveryID]; ok {
		if entry.slotReleased && w.slotReleasedCount > 0 {
			w.slotReleasedCount--
		}
		delete(w.active, deliveryID)
	}
	w.notifyActiveChanged()
	shouldFlush := w.maybeTriggerAckFlushLocked()
	shouldInterruptPull := w.stopped && !w.hasActiveLeasesLocked()
	w.mu.Unlock()
	if shouldInterruptPull {
		w.Connection.interrupt()
	}
	if shouldFlush {
		go w.runAckFlushLoop()
	}
}

// signalStopLocked marks the worker stopped and wakes a pending waitOrStop.
// The caller holds w.mu; the channel is closed at most once.
func (w *Worker) signalStopLocked() {
	w.stopped = true
	w.stopOnce.Do(func() {
		if w.stopCh != nil {
			close(w.stopCh)
		}
	})
}

// waitOrStop waits for d, or returns as soon as Stop or Close is called, so a
// pending empty-pull wait or error backoff never delays the loop's exit. The
// timer is stopped when the stop wins. Outside Run (no channel) it is a plain
// wait.
func (w *Worker) waitOrStop(d time.Duration) {
	if w.isStopped() {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-w.stopCh: // a nil channel never fires
	case <-timer.C:
	}
}

// emptyPullDelay is the wait before the next pull after one that returned no
// jobs: 10 ms after a long poll, 50 ms after a non-blocking one (polling.ts).
func emptyPullDelay(pollTimeoutMs int) time.Duration {
	if pollTimeoutMs > 0 {
		return emptyLongPollDelay
	}
	return emptyPollDelay
}

func (w *Worker) emit(event string, args ...any) {
	w.mu.Lock()
	registered := w.listeners[event]
	if len(registered) == 0 {
		w.mu.Unlock()
		return
	}
	callbacks := make([]func(...any), len(registered))
	copy(callbacks, registered)
	w.mu.Unlock()
	for _, fn := range callbacks {
		func() {
			defer func() { _ = recover() }()
			fn(args...)
		}()
	}
}
