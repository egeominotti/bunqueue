package bunqueue

import "time"

const (
	ackCoalesceInterval  = time.Millisecond
	defaultAckBatchFloor = 64
)

type activeDelivery struct {
	jobID        string
	token        string
	transitioned bool
	ackSettling  bool
	lockLost     bool
}

type ackResult struct {
	applied bool
	err     error
}

type pendingAck struct {
	id     string
	result any
	token  string
	done   chan ackResult
}

// BatchSize exposes the clamped batch size (server PULLB cap is 1000).
func (w *Worker) BatchSize() int { return w.batchSize }

// HeartbeatIntervalS exposes the effective heartbeat interval (0 = disabled).
func (w *Worker) HeartbeatIntervalS() float64 { return w.heartbeatIntervalS }

func (w *Worker) isStopped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stopped
}

func (w *Worker) effectiveAckBatchMax() int {
	limit := max(w.batchSize, defaultAckBatchFloor)
	return min(max(1, limit), maxBatchCommandItems)
}

func (w *Worker) retireAckEligibilityLocked(deliveryID uint64) {
	if entry, ok := w.active[deliveryID]; ok && !entry.ackSettling {
		entry.ackSettling = true
		w.active[deliveryID] = entry
		if w.ackEligible > 0 {
			w.ackEligible--
		}
	}
}

func (w *Worker) retireAckAndCheckFlush(deliveryID uint64) {
	w.mu.Lock()
	w.retireAckEligibilityLocked(deliveryID)
	shouldFlush := w.maybeTriggerAckFlushLocked()
	w.mu.Unlock()
	if shouldFlush {
		go w.runAckFlushLoop()
	}
}

func (w *Worker) ackJob(deliveryID uint64, jobID string, result any, token string) (bool, error) {
	item := pendingAck{
		id:     jobID,
		result: result,
		token:  token,
		done:   make(chan ackResult, 1),
	}
	w.mu.Lock()
	w.retireAckEligibilityLocked(deliveryID)
	w.ackPending = append(w.ackPending, item)
	shouldFlush := w.maybeTriggerAckFlushLocked()
	w.mu.Unlock()
	if shouldFlush {
		go w.runAckFlushLoop()
	}
	outcome := <-item.done
	return outcome.applied, outcome.err
}

func (w *Worker) maybeTriggerAckFlushLocked() bool {
	if len(w.ackPending) == 0 || w.ackFlushing {
		return false
	}
	if len(w.ackPending) >= w.effectiveAckBatchMax() || w.ackEligible <= 0 {
		if w.ackTimer != nil {
			w.ackTimer.Stop()
			w.ackTimer = nil
			w.ackTimerSeq++
		}
		w.ackFlushing = true
		w.ackFlushWG.Add(1)
		return true
	}
	if w.ackTimer == nil {
		w.armAckTimerLocked()
	}
	return false
}

func (w *Worker) armAckTimerLocked() {
	w.ackTimerSeq++
	seq := w.ackTimerSeq
	w.ackTimer = time.AfterFunc(ackCoalesceInterval, func() {
		w.onAckTimer(seq)
	})
}

func (w *Worker) onAckTimer(seq uint64) {
	w.mu.Lock()
	if w.ackTimerSeq != seq {
		w.mu.Unlock()
		return
	}
	w.ackTimer = nil
	if len(w.ackPending) == 0 || w.ackFlushing {
		w.mu.Unlock()
		return
	}
	w.ackFlushing = true
	w.ackFlushWG.Add(1)
	w.mu.Unlock()
	w.runAckFlushLoop()
}

func (w *Worker) drainAckBatcher() {
	w.mu.Lock()
	var shouldFlush bool
	if w.ackTimer != nil {
		w.ackTimer.Stop()
		w.ackTimer = nil
		w.ackTimerSeq++
	}
	if len(w.ackPending) > 0 && !w.ackFlushing {
		w.ackFlushing = true
		w.ackFlushWG.Add(1)
		shouldFlush = true
	}
	w.mu.Unlock()
	if shouldFlush {
		w.runAckFlushLoop()
	}
	w.ackFlushWG.Wait()
}

func (w *Worker) runAckFlushLoop() {
	defer w.ackFlushWG.Done()
	for {
		w.mu.Lock()
		if len(w.ackPending) == 0 {
			w.ackFlushing = false
			w.mu.Unlock()
			return
		}
		n := min(len(w.ackPending), w.effectiveAckBatchMax())
		batch := make([]pendingAck, n)
		copy(batch, w.ackPending[:n])
		clear(w.ackPending[:n])
		w.ackPending = w.ackPending[n:]
		if len(w.ackPending) == 0 {
			w.ackPending = nil
		}
		w.mu.Unlock()

		w.flushAckBatch(batch)

		w.mu.Lock()
		if len(w.ackPending) == 0 {
			w.ackFlushing = false
			w.mu.Unlock()
			return
		}
		if len(w.ackPending) < w.effectiveAckBatchMax() && w.ackEligible > 0 {
			w.ackFlushing = false
			if w.ackTimer == nil {
				w.armAckTimerLocked()
			}
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()
	}
}

func (w *Worker) flushSingleAck(item pendingAck) {
	ackCmd := map[string]any{
		"cmd":    "ACK",
		"id":     item.id,
		"result": item.result,
	}
	if item.token != "" {
		ackCmd["token"] = item.token
	}
	if w.retention.removeOnCompleteWire != nil {
		ackCmd["removeOnComplete"] = w.retention.removeOnCompleteWire
	}
	response, err := w.callTerminalWithRetry(ackCmd)
	if err != nil {
		item.done <- ackResult{err: err}
		return
	}
	applied, outcomeErr := terminalOutcomeApplied(response)
	item.done <- ackResult{applied: applied, err: outcomeErr}
}

func (w *Worker) flushAckBatch(batch []pendingAck) {
	if len(batch) == 1 {
		w.flushSingleAck(batch[0])
		return
	}
	ids := make([]any, len(batch))
	results := make([]any, len(batch))
	tokens := make([]any, len(batch))
	hasToken := false
	for i, item := range batch {
		ids[i] = item.id
		results[i] = item.result
		tokens[i] = item.token
		if item.token != "" {
			hasToken = true
		}
	}
	cmd := map[string]any{
		"cmd":     "ACKB",
		"ids":     ids,
		"results": results,
	}
	if hasToken {
		cmd["tokens"] = tokens
	}
	if w.retention.removeOnCompleteWire != nil {
		removeOnCompletes := make([]any, len(batch))
		for i := range batch {
			removeOnCompletes[i] = w.retention.removeOnCompleteWire
		}
		cmd["removeOnCompletes"] = removeOnCompletes
	}
	response, err := w.callAckBatchWithRetry(cmd)
	if err != nil {
		if isItemPermanentAckError(err) || isBatchEncodeError(err) {
			for _, item := range batch {
				w.flushSingleAck(item)
			}
			return
		}
		for _, item := range batch {
			item.done <- ackResult{err: err}
		}
		return
	}
	ignored, outcomeErr := ackBatchIgnoredSet(response, batch)
	if outcomeErr != nil {
		for _, item := range batch {
			item.done <- ackResult{err: outcomeErr}
		}
		return
	}
	for i, item := range batch {
		item.done <- ackResult{applied: !ignored[i]}
	}
}
