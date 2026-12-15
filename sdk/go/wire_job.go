package bunqueue

// Bit flags tracking field presence and non-null status on wireJob so RawMap()
// reproduces every wire field losslessly without allocating maps on PULLB/GetJobs.
const (
	wjID uint64 = 1 << iota
	wjQueue
	wjName
	wjData
	wjPriority
	wjCreatedAt
	wjLifo
	wjRunAt
	wjStartedAt
	wjCompletedAt
	wjAttempts
	wjMaxAttempts
	wjBackoff
	wjBackoffConfig
	wjTTL
	wjTimeout
	wjUniqueKey
	wjCronName
	wjCustomID
	wjDependsOn
	wjParentID
	wjChildrenIDs
	wjChildrenCompleted
	wjTags
	wjGroupID
	wjProgress
	wjProgressMessage
	wjStacktrace
	wjRemoveOnComplete
	wjRemoveOnFail
	wjRepeat
	wjLastHeartbeat
	wjStallTimeout
	wjStallCount
	wjStackTraceLimit
	wjKeepLogs
	wjSizeLimit
	wjFailParentOnFailure
	wjRemoveDepOnFailure
	wjContinueParentOnFailure
	wjIgnoreDepOnFailure
	wjDedupTTL
	wjDedupExtend
	wjDedupReplace
	wjDedupKeepLast
	wjDedupNextJob
	wjDebounceID
	wjDebounceTTL
	wjWeight
	wjDurable
	wjManuallyParked
	wjDynamicChildStartedAt
	wjProcessedBy
	wjCheckpointResult
	wjTelemetry
	wjTimeline
	wjState
	wjReturnvalue
	wjFailedReason
)

type wireTimelineEntry struct {
	state      string
	timestamp  int64
	worker     string
	errMsg     string
	attempt    int
	hasWorker  bool
	hasErr     bool
	hasAttempt bool
}

type wireJob struct {
	present, nonNull uint64
	idIsStr          bool

	id, queue, name, uniqueKey, cronName, customID, parentID string
	groupID, progressMessage, debounceID, processedBy        string
	state, failedReason                                      string

	data, backoffConfig, repeat, dedupNextJob any
	checkpointResult, telemetry, returnvalue  any
	removeOnCompleteAny, removeOnFailAny      any

	priority, createdAt, runAt, startedAt, completedAt   int64
	backoff, ttl, timeout, lastHeartbeat, stallTimeout   int64
	keepLogs, sizeLimit, dedupTTL, debounceTTL, weight   int64
	dynamicChildStartedAt                                int64
	attempts, maxAttempts, childrenCompleted, stallCount int
	stackTraceLimit                                      int
	progress                                             float64

	lifo, removeOnCompleteBool, removeOnFailBool bool
	failParentOnFailure, removeDepOnFailure      bool
	continueParentOnFailure, ignoreDepOnFailure  bool
	dedupExtend, dedupReplace, dedupKeepLast     bool
	durable, manuallyParked                      bool

	dependsOn, childrenIds, tags, stacktrace []string

	timelineBuf      [2]wireTimelineEntry
	timelineLen      int
	timelineOverflow []wireTimelineEntry
	timelineAny      any

	extra map[string]any
}

func (w *wireJob) hasNonNull(bit uint64) bool { return w.nonNull&bit != 0 }
func (w *wireJob) mark(bit uint64)            { w.present |= bit; w.nonNull |= bit }
func (w *wireJob) markNull(bit uint64)        { w.present |= bit; w.nonNull &^= bit }

func (w *wireJob) setExtra(key string, val any) {
	if w.extra == nil {
		w.extra = make(map[string]any, 2)
	}
	w.extra[key] = val
}

func decodeWireJob(r *mpReader, expectedQueue, expectedWorker string) (*wireJob, bool, error) {
	n, ok, err := r.readMapHeader()
	if err != nil || !ok {
		return nil, ok, err
	}
	w := &wireJob{}
	for range n {
		k, err := r.readKeyBytes()
		if err != nil {
			return nil, false, err
		}
		if err := w.decodeField(r, k, expectedQueue, expectedWorker); err != nil {
			return nil, false, err
		}
	}
	return w, true, nil
}

func (w *wireJob) decodeField(r *mpReader, k []byte, expectedQueue, expectedWorker string) error {
	switch string(k) {
	case "id":
		if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
			w.id, w.idIsStr = "", false
			w.markNullKey(wjID, k)
			return err
		}
		if s, ok, err := r.readString(); err != nil {
			return err
		} else if ok {
			w.id, w.idIsStr = s, true
			w.markKey(wjID, k)
			return nil
		}
		v, err := r.readAny()
		if err != nil {
			return err
		}
		w.id, w.idIsStr = toIDString(v), false
		w.clear(wjID)
		w.setExtra("id", v)
		return nil
	case "queue":
		return w.readInternStr(r, k, wjQueue, expectedQueue, &w.queue)
	case "name":
		return w.readStrField(r, k, wjName, &w.name)
	case "data":
		return w.readAnyField(r, wjData, &w.data)
	case "priority":
		return w.readInt64Field(r, k, wjPriority, &w.priority)
	case "createdAt":
		return w.readInt64Field(r, k, wjCreatedAt, &w.createdAt)
	case "lifo":
		return w.readBoolField(r, k, wjLifo, &w.lifo)
	case "runAt":
		return w.readInt64Field(r, k, wjRunAt, &w.runAt)
	case "startedAt":
		return w.readInt64Field(r, k, wjStartedAt, &w.startedAt)
	case "completedAt":
		return w.readInt64Field(r, k, wjCompletedAt, &w.completedAt)
	case "attempts":
		return w.readIntField(r, k, wjAttempts, &w.attempts)
	case "maxAttempts":
		return w.readIntField(r, k, wjMaxAttempts, &w.maxAttempts)
	case "backoff":
		return w.readInt64Field(r, k, wjBackoff, &w.backoff)
	case "backoffConfig":
		return w.readAnyField(r, wjBackoffConfig, &w.backoffConfig)
	case "ttl":
		return w.readInt64Field(r, k, wjTTL, &w.ttl)
	case "timeout":
		return w.readInt64Field(r, k, wjTimeout, &w.timeout)
	case "uniqueKey":
		return w.readStrField(r, k, wjUniqueKey, &w.uniqueKey)
	case "cronName":
		return w.readStrField(r, k, wjCronName, &w.cronName)
	case "customId":
		return w.readStrField(r, k, wjCustomID, &w.customID)
	case "dependsOn":
		return w.readIDSliceField(r, k, wjDependsOn, &w.dependsOn)
	case "parentId":
		return w.readStrField(r, k, wjParentID, &w.parentID)
	case "childrenIds":
		return w.readIDSliceField(r, k, wjChildrenIDs, &w.childrenIds)
	case "childrenCompleted":
		return w.readIntField(r, k, wjChildrenCompleted, &w.childrenCompleted)
	case "tags":
		return w.readTagsField(r, k)
	case "groupId":
		return w.readStrField(r, k, wjGroupID, &w.groupID)
	case "progress":
		return w.readFloatField(r, k, wjProgress, &w.progress)
	case "progressMessage":
		return w.readStrField(r, k, wjProgressMessage, &w.progressMessage)
	case "stacktrace":
		return w.readIDSliceField(r, k, wjStacktrace, &w.stacktrace)
	case "removeOnComplete":
		return w.readKeepJobsField(r, wjRemoveOnComplete, &w.removeOnCompleteBool, &w.removeOnCompleteAny)
	case "removeOnFail":
		return w.readKeepJobsField(r, wjRemoveOnFail, &w.removeOnFailBool, &w.removeOnFailAny)
	case "repeat":
		return w.readAnyField(r, wjRepeat, &w.repeat)
	case "lastHeartbeat":
		return w.readInt64Field(r, k, wjLastHeartbeat, &w.lastHeartbeat)
	case "stallTimeout":
		return w.readInt64Field(r, k, wjStallTimeout, &w.stallTimeout)
	case "stallCount":
		return w.readIntField(r, k, wjStallCount, &w.stallCount)
	case "stackTraceLimit":
		return w.readIntField(r, k, wjStackTraceLimit, &w.stackTraceLimit)
	case "keepLogs":
		return w.readInt64Field(r, k, wjKeepLogs, &w.keepLogs)
	case "sizeLimit":
		return w.readInt64Field(r, k, wjSizeLimit, &w.sizeLimit)
	case "failParentOnFailure":
		return w.readBoolField(r, k, wjFailParentOnFailure, &w.failParentOnFailure)
	case "removeDependencyOnFailure":
		return w.readBoolField(r, k, wjRemoveDepOnFailure, &w.removeDepOnFailure)
	case "continueParentOnFailure":
		return w.readBoolField(r, k, wjContinueParentOnFailure, &w.continueParentOnFailure)
	case "ignoreDependencyOnFailure":
		return w.readBoolField(r, k, wjIgnoreDepOnFailure, &w.ignoreDepOnFailure)
	case "deduplicationTtl":
		return w.readInt64Field(r, k, wjDedupTTL, &w.dedupTTL)
	case "deduplicationExtend":
		return w.readBoolField(r, k, wjDedupExtend, &w.dedupExtend)
	case "deduplicationReplace":
		return w.readBoolField(r, k, wjDedupReplace, &w.dedupReplace)
	case "deduplicationKeepLastIfActive":
		return w.readBoolField(r, k, wjDedupKeepLast, &w.dedupKeepLast)
	case "deduplicationNextJob":
		return w.readAnyField(r, wjDedupNextJob, &w.dedupNextJob)
	case "debounceId":
		return w.readStrField(r, k, wjDebounceID, &w.debounceID)
	case "debounceTtl":
		return w.readInt64Field(r, k, wjDebounceTTL, &w.debounceTTL)
	case "weight":
		return w.readWeightField(r, k)
	case "durable":
		return w.readBoolField(r, k, wjDurable, &w.durable)
	case "manuallyParked":
		return w.readBoolField(r, k, wjManuallyParked, &w.manuallyParked)
	case "dynamicChildStartedAt":
		return w.readInt64Field(r, k, wjDynamicChildStartedAt, &w.dynamicChildStartedAt)
	case "processedBy":
		return w.readInternStr(r, k, wjProcessedBy, expectedWorker, &w.processedBy)
	case "checkpointResult":
		return w.readAnyField(r, wjCheckpointResult, &w.checkpointResult)
	case "telemetry":
		return w.readAnyField(r, wjTelemetry, &w.telemetry)
	case "timeline":
		return w.readTimelineField(r)
	case "state":
		return w.readStateField(r, k)
	case "returnvalue":
		return w.readAnyField(r, wjReturnvalue, &w.returnvalue)
	case "failedReason":
		return w.readStrField(r, k, wjFailedReason, &w.failedReason)
	default:
		v, err := r.readAny()
		if err != nil {
			return err
		}
		w.setExtra(string(k), v)
		return nil
	}
}
