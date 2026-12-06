package bunqueue

import "time"

func (w *Worker) pollOnce() error {
	if w.isStopped() {
		return nil
	}
	// Registration, Heartbeat and UnregisterWorker share w.heartbeatConnection
	// so PostgreSQL clientId fencing always matches and never blocks behind PULLB.
	pullGen := w.Connection.Generation()
	if !w.heartbeatConnection.IsConnected() ||
		w.heartbeatConnection.Generation() != w.registeredGenerationSnapshot() ||
		(pullGen >= 0 && pullGen != w.lastPullGenerationSnapshot()) {
		if err := w.safeRegister(); err != nil {
			return err
		}
	}
	free := w.freeSlots()
	if free <= 0 {
		w.waitOrStop(20 * time.Millisecond)
		return nil
	}
	command := map[string]any{
		"cmd":     "PULLB",
		"queue":   w.Queue,
		"count":   min(free, w.batchSize),
		"timeout": w.pollTimeoutMs,
		"owner":   w.WorkerID,
		"lockTtl": w.lockTtlMs,
	}
	if w.group != nil {
		command["group"] = w.group
	}
	response, err := w.Connection.CallTimeout(
		command,
		time.Duration(w.pollTimeoutMs)*time.Millisecond+10*time.Second,
	)
	if err != nil {
		return err
	}
	w.setLastPullGeneration(w.Connection.Generation())
	jobs := asSlice(response["jobs"])
	tokens := asSlice(response["tokens"])
	if len(jobs) == 0 {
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
	w.mu.Lock()
	w.wasBusy = true
	w.mu.Unlock()
	for i, rawAny := range jobs {
		raw := asMap(rawAny)
		token := ""
		if i < len(tokens) {
			token = asString(tokens[i])
		}
		jobID := toIDString(raw["id"])
		w.mu.Lock()
		w.nextDelivery++
		deliveryID := w.nextDelivery
		w.active[deliveryID] = activeDelivery{jobID: jobID, token: token}
		w.mu.Unlock()
		w.slots <- struct{}{} // bounded pool: blocks when concurrency is saturated
		w.inFlight.Add(1)
		go w.runJob(deliveryID, raw, token)
	}
	return nil
}

func (w *Worker) freeSlots() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.concurrency - len(w.active)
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

func (w *Worker) setLastPullGeneration(gen int) {
	w.mu.Lock()
	w.lastPullGeneration = gen
	w.mu.Unlock()
}
