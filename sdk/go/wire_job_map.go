package bunqueue

func internJobState(b []byte) string {
	switch string(b) {
	case "waiting":
		return "waiting"
	case "active":
		return "active"
	case "completed":
		return "completed"
	case "failed":
		return "failed"
	case "delayed":
		return "delayed"
	case "prioritized":
		return "prioritized"
	case "waiting-children":
		return "waiting-children"
	default:
		return string(b)
	}
}

func (w *wireJob) readTimelineField(r *mpReader) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		w.timelineLen = 0
		w.timelineOverflow = nil
		w.timelineAny = nil
		w.markNull(wjTimeline)
		return err
	}
	startPos := r.pos
	n, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		v, err := r.readAny()
		if err != nil {
			return err
		}
		w.timelineLen = 0
		w.timelineOverflow = nil
		w.timelineAny = v
		w.mark(wjTimeline)
		return nil
	}
	w.mark(wjTimeline)
	w.timelineLen = 0
	w.timelineOverflow = nil
	w.timelineAny = nil
	for range n {
		entry, ok, err := decodeTimelineEntry(r)
		if err != nil {
			return err
		}
		if !ok {
			r.pos = startPos
			v, err := r.readAny()
			if err != nil {
				return err
			}
			w.timelineLen = 0
			w.timelineOverflow = nil
			w.timelineAny = v
			return nil
		}
		if w.timelineLen < len(w.timelineBuf) {
			w.timelineBuf[w.timelineLen] = entry
			w.timelineLen++
		} else {
			w.timelineOverflow = append(w.timelineOverflow, entry)
		}
	}
	return nil
}

func decodeTimelineEntry(r *mpReader) (wireTimelineEntry, bool, error) {
	var e wireTimelineEntry
	n, ok, err := r.readMapHeader()
	if err != nil || !ok {
		return e, false, err
	}
	var hasState, hasTimestamp bool
	for range n {
		k, err := r.readKeyBytes()
		if err != nil {
			return e, false, err
		}
		switch string(k) {
		case "state":
			if hasState {
				return e, false, nil
			}
			b, ok, err := r.readStrBytes()
			if err != nil || !ok {
				return e, false, err
			}
			e.state, hasState = internJobState(b), true
		case "timestamp":
			if hasTimestamp {
				return e, false, nil
			}
			ts, ok, err := r.readInt64()
			if err != nil || !ok {
				return e, false, err
			}
			e.timestamp, hasTimestamp = ts, true
		case "worker":
			if e.hasWorker {
				return e, false, nil
			}
			s, ok, err := r.readString()
			if err != nil || !ok {
				return e, false, err
			}
			e.worker, e.hasWorker = s, true
		case "error":
			if e.hasErr {
				return e, false, nil
			}
			s, ok, err := r.readString()
			if err != nil || !ok {
				return e, false, err
			}
			e.errMsg, e.hasErr = s, true
		case "attempt":
			if e.hasAttempt {
				return e, false, nil
			}
			a, ok, err := r.readInt64()
			if err != nil || !ok {
				return e, false, err
			}
			e.attempt, e.hasAttempt = int(a), true
		default:
			return e, false, nil
		}
	}
	if !hasState || !hasTimestamp {
		return e, false, nil
	}
	return e, true, nil
}

func stringsToAnySlice(items []string) []any {
	out := make([]any, len(items))
	for i, s := range items {
		out[i] = s
	}
	return out
}

func timelineEntryToMap(e wireTimelineEntry) map[string]any {
	m := make(map[string]any, 5)
	m["state"] = e.state
	m["timestamp"] = e.timestamp
	if e.hasWorker {
		m["worker"] = e.worker
	}
	if e.hasErr {
		m["error"] = e.errMsg
	}
	if e.hasAttempt {
		m["attempt"] = e.attempt
	}
	return m
}

func (w *wireJob) toMap() map[string]any {
	m := make(map[string]any, 52+len(w.extra))
	put := func(bit uint64, key string, val any) {
		if w.present&bit == 0 {
			return
		}
		if w.nonNull&bit == 0 {
			m[key] = nil
		} else {
			m[key] = val
		}
	}
	put(wjID, "id", w.id)
	put(wjQueue, "queue", w.queue)
	put(wjName, "name", w.name)
	put(wjData, "data", w.data)
	put(wjPriority, "priority", w.priority)
	put(wjCreatedAt, "createdAt", w.createdAt)
	put(wjLifo, "lifo", w.lifo)
	put(wjRunAt, "runAt", w.runAt)
	put(wjStartedAt, "startedAt", w.startedAt)
	put(wjCompletedAt, "completedAt", w.completedAt)
	put(wjAttempts, "attempts", w.attempts)
	put(wjMaxAttempts, "maxAttempts", w.maxAttempts)
	put(wjBackoff, "backoff", w.backoff)
	put(wjBackoffConfig, "backoffConfig", w.backoffConfig)
	put(wjTTL, "ttl", w.ttl)
	put(wjTimeout, "timeout", w.timeout)
	put(wjUniqueKey, "uniqueKey", w.uniqueKey)
	put(wjCronName, "cronName", w.cronName)
	put(wjCustomID, "customId", w.customID)
	put(wjDependsOn, "dependsOn", stringsToAnySlice(w.dependsOn))
	put(wjParentID, "parentId", w.parentID)
	put(wjChildrenIDs, "childrenIds", stringsToAnySlice(w.childrenIds))
	put(wjChildrenCompleted, "childrenCompleted", w.childrenCompleted)
	put(wjTags, "tags", stringsToAnySlice(w.tags))
	put(wjGroupID, "groupId", w.groupID)
	put(wjProgress, "progress", w.progress)
	put(wjProgressMessage, "progressMessage", w.progressMessage)
	put(wjStacktrace, "stacktrace", stringsToAnySlice(w.stacktrace))
	if w.removeOnCompleteAny != nil {
		put(wjRemoveOnComplete, "removeOnComplete", w.removeOnCompleteAny)
	} else {
		put(wjRemoveOnComplete, "removeOnComplete", w.removeOnCompleteBool)
	}
	if w.removeOnFailAny != nil {
		put(wjRemoveOnFail, "removeOnFail", w.removeOnFailAny)
	} else {
		put(wjRemoveOnFail, "removeOnFail", w.removeOnFailBool)
	}
	put(wjRepeat, "repeat", w.repeat)
	put(wjLastHeartbeat, "lastHeartbeat", w.lastHeartbeat)
	put(wjStallTimeout, "stallTimeout", w.stallTimeout)
	put(wjStallCount, "stallCount", w.stallCount)
	put(wjStackTraceLimit, "stackTraceLimit", w.stackTraceLimit)
	put(wjKeepLogs, "keepLogs", w.keepLogs)
	put(wjSizeLimit, "sizeLimit", w.sizeLimit)
	put(wjFailParentOnFailure, "failParentOnFailure", w.failParentOnFailure)
	put(wjRemoveDepOnFailure, "removeDependencyOnFailure", w.removeDepOnFailure)
	put(wjContinueParentOnFailure, "continueParentOnFailure", w.continueParentOnFailure)
	put(wjIgnoreDepOnFailure, "ignoreDependencyOnFailure", w.ignoreDepOnFailure)
	put(wjDedupTTL, "deduplicationTtl", w.dedupTTL)
	put(wjDedupExtend, "deduplicationExtend", w.dedupExtend)
	put(wjDedupReplace, "deduplicationReplace", w.dedupReplace)
	put(wjDedupKeepLast, "deduplicationKeepLastIfActive", w.dedupKeepLast)
	put(wjDedupNextJob, "deduplicationNextJob", w.dedupNextJob)
	put(wjDebounceID, "debounceId", w.debounceID)
	put(wjDebounceTTL, "debounceTtl", w.debounceTTL)
	put(wjWeight, "weight", w.weight)
	put(wjDurable, "durable", w.durable)
	put(wjManuallyParked, "manuallyParked", w.manuallyParked)
	put(wjDynamicChildStartedAt, "dynamicChildStartedAt", w.dynamicChildStartedAt)
	put(wjProcessedBy, "processedBy", w.processedBy)
	put(wjCheckpointResult, "checkpointResult", w.checkpointResult)
	put(wjTelemetry, "telemetry", w.telemetry)
	if w.present&wjTimeline != 0 {
		if w.nonNull&wjTimeline == 0 {
			m["timeline"] = nil
		} else if w.timelineAny != nil {
			m["timeline"] = w.timelineAny
		} else {
			total := w.timelineLen + len(w.timelineOverflow)
			tl := make([]any, 0, total)
			for i := range w.timelineLen {
				tl = append(tl, timelineEntryToMap(w.timelineBuf[i]))
			}
			for _, e := range w.timelineOverflow {
				tl = append(tl, timelineEntryToMap(e))
			}
			m["timeline"] = tl
		}
	}
	put(wjState, "state", w.state)
	put(wjReturnvalue, "returnvalue", w.returnvalue)
	put(wjFailedReason, "failedReason", w.failedReason)
	for k, v := range w.extra {
		m[k] = v
	}
	return m
}
