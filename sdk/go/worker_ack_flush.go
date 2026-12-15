package bunqueue

import "time"

func (w *Worker) settlePendingAck(item pendingAck, applied bool, err error) {
	if item.done != nil {
		item.done <- ackResult{applied: applied, err: err}
		return
	}
	w.mu.Lock()
	if entry, ok := w.active[item.deliveryID]; ok {
		if entry.slotReleased && w.slotReleasedCount > 0 {
			w.slotReleasedCount--
		}
		delete(w.active, item.deliveryID)
	}
	if err == nil && applied {
		w.processed++
	}
	w.notifyActiveChanged()
	shouldInterruptPull := w.stopped && !w.hasActiveLeasesLocked()
	w.mu.Unlock()
	if shouldInterruptPull {
		w.Connection.interrupt()
	}
	if err != nil {
		w.emit("error", err)
		return
	}
	if !applied {
		return
	}
	w.emit("completed", item.job, item.result)
}

func (w *Worker) callAckWithRetry(
	command map[string]any,
	decode func(body []byte, expectedReqID string) (frameEnvelope, error),
	stopOnErr func(error) bool,
) error {
	var lastErr error
	for attempt := 0; attempt <= terminalMaxRetries; attempt++ {
		_, err := w.commandConnection.callTypedWithGen(command, 0, nil, decode)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == terminalMaxRetries || (stopOnErr != nil && stopOnErr(err)) || !isTransientTerminalError(err) {
			return err
		}
		delay := jitteredDuration(terminalRetryBackoff[min(attempt, len(terminalRetryBackoff)-1)])
		time.Sleep(delay)
	}
	return lastErr
}

func (w *Worker) flushSingleAck(item pendingAck) {
	ackCmd := map[string]any{
		"cmd":    "ACK",
		"id":     item.id,
		"result": item.result,
		"reqId":  "",
	}
	if item.token != "" {
		ackCmd["token"] = item.token
	}
	if w.retention.removeOnCompleteWire != nil {
		ackCmd["removeOnComplete"] = w.retention.removeOnCompleteWire
	}
	var reply terminalOutcomeReply
	if err := w.callAckWithRetry(ackCmd, reply.decode, nil); err != nil {
		w.settlePendingAck(item, false, err)
		return
	}
	w.settlePendingAck(item, reply.applied, reply.err)
}

func (w *Worker) flushAckBatch(batch []pendingAck) {
	if len(batch) == 1 {
		w.flushSingleAck(batch[0])
		return
	}
	ids := make([]string, len(batch))
	results := make([]any, len(batch))
	var tokens []string
	for i, item := range batch {
		ids[i] = item.id
		results[i] = item.result
		if item.token != "" {
			if tokens == nil {
				tokens = make([]string, len(batch))
			}
			tokens[i] = item.token
		}
	}
	cmd := map[string]any{
		"cmd":     "ACKB",
		"ids":     ids,
		"results": results,
		"reqId":   "",
	}
	if tokens != nil {
		cmd["tokens"] = tokens
	}
	if w.retention.removeOnCompleteWire != nil {
		removeOnCompletes := make([]any, len(batch))
		for i := range batch {
			removeOnCompletes[i] = w.retention.removeOnCompleteWire
		}
		cmd["removeOnCompletes"] = removeOnCompletes
	}
	var reply ackBatchReply
	err := w.callAckWithRetry(cmd, reply.decode, isBatchEncodeError)
	if err != nil {
		if isItemPermanentAckError(err) || isBatchEncodeError(err) {
			for _, item := range batch {
				w.flushSingleAck(item)
			}
			return
		}
		for _, item := range batch {
			w.settlePendingAck(item, false, err)
		}
		return
	}
	ignored, outcomeErr := reply.validate(batch)
	if outcomeErr != nil {
		for _, item := range batch {
			w.settlePendingAck(item, false, outcomeErr)
		}
		return
	}
	for i, item := range batch {
		w.settlePendingAck(item, ignored == nil || !ignored[i], nil)
	}
}
