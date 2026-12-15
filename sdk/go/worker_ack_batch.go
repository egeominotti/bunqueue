package bunqueue

import (
	"sync"
	"time"
)

const (
	ackCoalesceInterval  = time.Millisecond
	defaultAckBatchFloor = 64
	ackBufRecycleCapMin  = 256
)

type workerAckBatcher struct {
	ackEligible       int
	slotReleasedCount int
	ackPending        []pendingAck
	ackFlushBuf       []pendingAck
	ackFlushing       bool
	ackTimer          *time.Timer
	ackTimerSeq       uint64
	ackFlushWG        sync.WaitGroup
}

type activeDelivery struct {
	jobID        string
	token        string
	transitioned bool
	ackRetired   bool
	slotReleased bool
	lockLost     bool
}

type ackResult struct {
	applied bool
	err     error
}

type pendingAck struct {
	deliveryID uint64
	job        *Job
	id         string
	result     any
	token      string
	done       chan ackResult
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
	if entry, ok := w.active[deliveryID]; ok && !entry.ackRetired {
		entry.ackRetired = true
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

// enqueueAck submits a processor completion to the async ACK batcher without
// allocating a per-job response channel or blocking the processor slot.
func (w *Worker) enqueueAck(deliveryID uint64, job *Job, result any, token string) {
	item := pendingAck{
		deliveryID: deliveryID,
		job:        job,
		id:         job.ID(),
		result:     result,
		token:      token,
	}
	w.mu.Lock()
	if entry, ok := w.active[deliveryID]; ok {
		if !entry.slotReleased {
			entry.slotReleased = true
			w.slotReleasedCount++
		}
		if !entry.ackRetired {
			entry.ackRetired = true
			if w.ackEligible > 0 {
				w.ackEligible--
			}
		}
		w.active[deliveryID] = entry
	}
	w.ackPending = append(w.ackPending, item)
	w.notifyActiveChanged()
	shouldFlush := w.maybeTriggerAckFlushLocked()
	w.mu.Unlock()
	if shouldFlush {
		go w.runAckFlushLoop()
	}
}

// ackJob synchronously enqueues and awaits a single ACK outcome (used by
// internal tests exercising retention and batcher paths directly).
func (w *Worker) ackJob(deliveryID uint64, jobID string, result any, token string) (bool, error) {
	item := pendingAck{
		deliveryID: deliveryID,
		id:         jobID,
		result:     result,
		token:      token,
		done:       make(chan ackResult, 1),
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
		maxBatch := w.effectiveAckBatchMax()
		var batch []pendingAck
		if len(w.ackPending) <= maxBatch {
			batch = w.ackPending
			w.ackPending = w.ackFlushBuf[:0]
			w.ackFlushBuf = nil
		} else {
			if cap(w.ackFlushBuf) < maxBatch {
				w.ackFlushBuf = make([]pendingAck, maxBatch)
			}
			batch = w.ackFlushBuf[:maxBatch]
			copy(batch, w.ackPending[:maxBatch])
			rem := len(w.ackPending) - maxBatch
			copy(w.ackPending[:rem], w.ackPending[maxBatch:])
			clear(w.ackPending[rem:])
			w.ackPending = w.ackPending[:rem]
			w.ackFlushBuf = nil
		}
		w.mu.Unlock()

		w.flushAckBatch(batch)

		clear(batch)
		capLimit := max(ackBufRecycleCapMin, maxBatch)

		w.mu.Lock()
		if cap(batch) <= capLimit && cap(batch) > cap(w.ackFlushBuf) {
			w.ackFlushBuf = batch[:0]
		}
		if len(w.ackPending) == 0 {
			if cap(w.ackPending) > capLimit {
				w.ackPending = nil
			} else {
				w.ackPending = w.ackPending[:0]
			}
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
