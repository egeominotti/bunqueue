package bunqueue

import (
	"fmt"
	"runtime/debug"
	"strings"
	"time"
)

func (w *Worker) runJob(deliveryID uint64, raw map[string]any, token string) {
	job := newJob(raw, w.commandConnection, token)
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
	if procErr != nil {
		w.failJob(job, token, procErr, raw, release)
		return
	}
	// Preserve explicit nil result so (nil, nil) persists null on the broker.
	ackCmd := map[string]any{
		"cmd":    "ACK",
		"id":     job.ID(),
		"result": result,
	}
	if token != "" {
		ackCmd["token"] = token
	}
	response, err := w.callTerminalWithRetry(ackCmd)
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
	w.processed++
	w.mu.Unlock()
	w.emit("completed", job, result)
}

func (w *Worker) invokeProcessor(job *Job) (result any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recErr, ok := recovered.(error); ok {
				var unrec *UnrecoverableError
				if asUnrecoverable(recErr, &unrec) {
					err = &panicError{message: recErr.Error(), stack: debug.Stack(), unrecoverable: true}
					return
				}
				err = &panicError{message: recErr.Error(), stack: debug.Stack()}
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
}

func (e *panicError) Error() string { return e.message }

func (w *Worker) failJob(job *Job, token string, procErr error, raw map[string]any, release func()) {
	cap := asInt(raw["stackTraceLimit"])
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
	response, err := w.callTerminalWithRetry(compact(map[string]any{
		"cmd": "FAIL", "id": job.ID(), "token": nonEmpty(token), "error": message,
		"stack": stack, "unrecoverable": unrecoverable,
	}))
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

func (w *Worker) finishJob(deliveryID uint64, _ string, _ string) {
	w.mu.Lock()
	delete(w.active, deliveryID)
	w.mu.Unlock()
}

// signalStopLocked marks the worker stopped and wakes a pending waitOrStop.
// The caller holds w.mu; the channel is closed at most once.
func (w *Worker) signalStopLocked() {
	w.stopped = true
	if w.stopCh != nil {
		close(w.stopCh)
		w.stopCh = nil
	}
}

// waitOrStop waits for d, or returns as soon as Stop or Close is called, so a
// pending empty-pull wait or error backoff never delays the loop's exit. The
// timer is stopped when the stop wins. Outside Run (no channel) it is a plain
// wait.
func (w *Worker) waitOrStop(d time.Duration) {
	w.mu.Lock()
	stop, stopped := w.stopCh, w.stopped
	w.mu.Unlock()
	if stopped {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-stop: // a nil channel (no Run) never fires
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
	callbacks := append([]func(...any){}, w.listeners[event]...)
	w.mu.Unlock()
	for _, fn := range callbacks {
		func() {
			defer func() { _ = recover() }()
			fn(args...)
		}()
	}
}
