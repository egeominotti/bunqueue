package bunqueue

import "time"

const maxSafeInt int64 = (1 << 53) - 1 // JS Number.MAX_SAFE_INTEGER

func clampPullFilter(v int) int {
	if v <= 0 {
		return 0
	}
	if v64 := int64(v); v64 > maxSafeInt {
		v64 = maxSafeInt
		return int(v64)
	}
	return v
}

// MinWaitMs exposes the clamped minimum wait duration filter in ms (0 = disabled).
func (w *Worker) MinWaitMs() int { return w.minWaitMs }

// MinWaiting exposes the clamped minimum ready-queue depth filter (0 = disabled).
func (w *Worker) MinWaiting() int { return w.minWaiting }

type pulledJob struct {
	wire  *wireJob
	id    string
	token string
}

func (w *Worker) validateStart() error {
	if w.nameErr != nil {
		return w.nameErr
	}
	if w.tagsErr != nil {
		return w.tagsErr
	}
	if w.retention.err != nil {
		return w.retention.err
	}
	return nil
}

func (w *Worker) pollOnce() error {
	if err := w.validateStart(); err != nil {
		return err
	}
	if w.isStopped() {
		return nil
	}
	// Registration, Heartbeat and UnregisterWorker share w.heartbeatConnection
	// so PostgreSQL clientId fencing always matches and never blocks behind PULLB.
	prevPullGen := w.Connection.Generation()
	lastPullGen := w.lastPullGenerationSnapshot()
	pullGenChanged := lastPullGen >= 0 && prevPullGen >= 0 && prevPullGen != lastPullGen
	if pullGenChanged ||
		!w.heartbeatConnection.IsConnected() ||
		w.heartbeatConnection.Generation() != w.registeredGenerationSnapshot() {
		if pullGenChanged {
			w.invalidateRegistration()
			w.heartbeatConnection.Close()
		}
		if err := w.safeRegister(w.stopCh); err != nil {
			return err
		}
		if pullGenChanged {
			w.setLastPullGeneration(prevPullGen)
		}
		if w.isStopped() {
			return nil
		}
	}
	free := w.freeSlots()
	if free <= 0 {
		w.waitSlotOrStop(20 * time.Millisecond)
		return nil
	}
	command := map[string]any{
		"cmd":     "PULLB",
		"queue":   w.Queue,
		"count":   min(free, w.batchSize),
		"timeout": w.pollTimeoutMs,
		"owner":   w.WorkerID,
		"lockTtl": w.lockTtlMs,
		"reqId":   "",
	}
	if w.customName != "" {
		command["workerName"] = w.customName
	}
	if w.group != nil {
		command["group"] = w.group
	}
	if w.minWaitMs > 0 {
		command["minWaitMs"] = w.minWaitMs
	}
	if w.minWaiting > 0 {
		command["minWaiting"] = w.minWaiting
	}
	if len(w.tags) > 0 {
		command["tags"] = w.tags
	}
	reply := pullBatchReply{expectedQueue: w.Queue, expectedWorker: w.name}
	if _, err := w.Connection.callTypedWithGen(
		command,
		time.Duration(w.pollTimeoutMs)*time.Millisecond+10*time.Second,
		nil,
		reply.decode,
	); err != nil {
		return err
	}
	afterPullGen := w.Connection.Generation()
	if afterPullGen >= 0 {
		reconnected := (prevPullGen >= 0 && afterPullGen != prevPullGen) ||
			(lastPullGen >= 0 && afterPullGen != lastPullGen)
		if reconnected {
			// Disconnect stale heartbeat socket and re-register on the restarted broker
			// without dropping the batch already leased by this PULLB.
			w.invalidateRegistration()
			w.heartbeatConnection.Close()
			if regErr := w.safeRegister(w.stopCh); regErr != nil {
				if !w.isStopped() {
					w.emit("error", regErr)
				}
			} else {
				w.setLastPullGeneration(afterPullGen)
			}
		} else if lastPullGen < 0 {
			w.setLastPullGeneration(afterPullGen)
		}
	}

	batch, err := reply.validate()
	if err != nil {
		return err
	}
	if len(batch) == 0 {
		w.mu.Lock()
		drained := w.wasBusy && len(w.active) == 0
		if drained {
			w.wasBusy = false
		}
		w.mu.Unlock()
		if drained {
			w.emit("drained")
		}
		w.waitOrStop(emptyPullDelay(w.pollTimeoutMs))
		return nil
	}
	deliveryIDs := make([]uint64, len(batch))
	w.mu.Lock()
	if w.stopped {
		shouldInterruptPull := !w.hasActiveLeasesLocked()
		w.mu.Unlock()
		w.releaseStoppedPullBatch(batch)
		if shouldInterruptPull {
			w.Connection.interrupt()
		}
		return nil
	}
	w.wasBusy = true
	for i, item := range batch {
		w.nextDelivery++
		deliveryID := w.nextDelivery
		deliveryIDs[i] = deliveryID
		w.active[deliveryID] = activeDelivery{jobID: item.id, token: item.token}
	}
	w.ackEligible += len(batch)
	w.notifyActiveChanged()
	w.mu.Unlock()
	for i, item := range batch {
		w.slots <- struct{}{} // bounded pool: blocks when concurrency is saturated
		w.inFlight.Add(1)
		go w.runJob(deliveryIDs[i], item.wire, item.token)
	}
	return nil
}

func (w *Worker) waitSlotOrStop(d time.Duration) {
	if w.isStopped() || w.freeSlots() > 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	for !w.isStopped() && w.freeSlots() <= 0 {
		select {
		case <-w.stopCh:
			return
		case <-w.slotChanged:
		case <-timer.C:
			return
		}
	}
}

func (w *Worker) maxPendingAcks() int {
	limit := max(w.concurrency*4, w.effectiveAckBatchMax()*2)
	return min(max(1, limit), maxBatchCommandItems)
}

func (w *Worker) freeSlotsLocked() int {
	if w.slotReleasedCount >= w.maxPendingAcks() {
		return 0
	}
	remainingCap := w.maxPendingAcks() - len(w.active)
	if remainingCap <= 0 {
		return 0
	}
	processing := len(w.active) - w.slotReleasedCount
	return min(w.concurrency-processing, remainingCap)
}

func (w *Worker) freeSlots() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.freeSlotsLocked()
}

func (w *Worker) registeredGenerationSnapshot() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.registeredGeneration
}

func (w *Worker) lastPullGenerationSnapshot() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastPullGeneration
}

const stoppedPullReleaseTimeout = time.Second

func (w *Worker) releaseStoppedPullBatch(batch []pulledJob) {
	for _, item := range batch {
		_, err := w.commandConnection.CallTimeout(map[string]any{
			"cmd":   "MoveToWait",
			"id":    item.id,
			"token": item.token,
		}, stoppedPullReleaseTimeout)
		if err != nil && isConnectionOrTimeoutError(err) {
			return
		}
	}
}

func (w *Worker) setLastPullGeneration(gen int) {
	w.mu.Lock()
	w.lastPullGeneration = gen
	w.mu.Unlock()
}
