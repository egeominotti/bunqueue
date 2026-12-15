package bunqueue

import (
	"sync"
	"sync/atomic"
)

// Job is a job as seen by the client: the raw server fields plus per-id
// operations. The lock Token is set only on jobs pulled by a Worker.
type Job struct {
	Raw                    map[string]any
	Token                  string
	wire                   *wireJob
	rawOnce                sync.Once
	rawCache               map[string]any
	connection             *Connection
	externallyTransitioned atomic.Bool
	onTransition           func()
}

func newJob(raw map[string]any, connection *Connection, token string) *Job {
	return &Job{Raw: raw, Token: token, connection: connection}
}

func newWireJob(wire *wireJob, connection *Connection, token string) *Job {
	return &Job{wire: wire, Token: token, connection: connection}
}

// RawMap returns the raw server field map, lazily materializing and caching it
// once on jobs decoded via the typed wire path (PULLB / GetJobs). It is safe
// for concurrent use with Job accessors and does not mutate Job.Raw.
func (j *Job) RawMap() map[string]any {
	if j == nil {
		return nil
	}
	if j.Raw != nil {
		return j.Raw
	}
	if j.wire == nil {
		return nil
	}
	j.rawOnce.Do(func() {
		j.rawCache = j.wire.toMap()
	})
	return j.rawCache
}

func (j *Job) markExternallyTransitioned() {
	if j.Token == "" {
		return
	}
	if j.externallyTransitioned.CompareAndSwap(false, true) && j.onTransition != nil {
		j.onTransition()
	}
}

func (j *Job) isExternallyTransitioned() bool {
	return j.externallyTransitioned.Load()
}

// ID returns the server-assigned job id.
func (j *Job) ID() string {
	if j == nil {
		return ""
	}
	if j.Raw != nil {
		return toIDString(j.Raw["id"])
	}
	if j.wire != nil {
		return j.wire.id
	}
	return ""
}

// Name returns the top-level name, with legacy data-envelope compatibility.
func (j *Job) Name() string {
	if j == nil {
		return ""
	}
	if j.Raw != nil {
		if name, ok := j.Raw["name"].(string); ok {
			return name
		}
		return asString(asMap(j.Raw["data"])["name"])
	}
	if j.wire == nil {
		return ""
	}
	if j.wire.hasNonNull(wjName) {
		return j.wire.name
	}
	return asString(asMap(j.wire.data)["name"])
}

func unwrapLegacyData(raw any) any {
	data := asMap(raw)
	if _, ok := data["name"].(string); !ok {
		return raw
	}
	out := make(map[string]any, len(data))
	for key, value := range data {
		if key != "name" {
			out[key] = value
		}
	}
	return out
}

// Data preserves modern user data and unwraps only a legacy name envelope.
func (j *Job) Data() any {
	if j == nil {
		return nil
	}
	if j.Raw != nil {
		if _, ok := j.Raw["name"].(string); ok {
			return j.Raw["data"]
		}
		return unwrapLegacyData(j.Raw["data"])
	}
	if j.wire == nil {
		return nil
	}
	if j.wire.hasNonNull(wjName) {
		return j.wire.data
	}
	return unwrapLegacyData(j.wire.data)
}

// State returns the job state carried on the raw payload, if any.
func (j *Job) State() string {
	if j == nil {
		return ""
	}
	if j.Raw != nil {
		return asString(j.Raw["state"])
	}
	if j.wire != nil {
		return j.wire.state
	}
	return ""
}

// AttemptsMade returns how many attempts the job has consumed.
func (j *Job) AttemptsMade() int {
	if j == nil {
		return 0
	}
	if j.Raw != nil {
		return asInt(j.Raw["attempts"])
	}
	if j.wire != nil {
		return j.wire.attempts
	}
	return 0
}

// ChildrenIDs lists the ids of flow children, if any.
func (j *Job) ChildrenIDs() []string {
	if j == nil {
		return []string{}
	}
	if j.Raw != nil {
		return asStrings(j.Raw["childrenIds"])
	}
	if j.wire == nil || len(j.wire.childrenIds) == 0 {
		return []string{}
	}
	out := make([]string, len(j.wire.childrenIds))
	copy(out, j.wire.childrenIds)
	return out
}

// Stacktrace returns the persisted failure stack lines, if any.
func (j *Job) Stacktrace() []string {
	if j == nil {
		return nil
	}
	if j.Raw != nil {
		if j.Raw["stacktrace"] == nil {
			return nil
		}
		return asStrings(j.Raw["stacktrace"])
	}
	if j.wire == nil {
		return nil
	}
	if j.wire.hasNonNull(wjStacktrace) {
		out := make([]string, len(j.wire.stacktrace))
		copy(out, j.wire.stacktrace)
		return out
	}
	if j.wire.extra != nil && j.wire.extra["stacktrace"] != nil {
		return []string{}
	}
	return nil
}

// Weight returns the job's effective rate-limit weight (default 1 when omitted).
func (j *Job) Weight() int64 {
	if j == nil {
		return 1
	}
	if j.Raw != nil {
		return parseJobWeight(j.Raw["weight"])
	}
	if j.wire != nil && j.wire.weight > 1 {
		return j.wire.weight
	}
	return 1
}

// Tags returns a defensive copy of the job's routing tags, if any.
func (j *Job) Tags() []string {
	if j == nil {
		return nil
	}
	if j.Raw != nil {
		return parseJobTags(j.Raw["tags"])
	}
	if j.wire == nil || len(j.wire.tags) == 0 {
		return nil
	}
	out := make([]string, len(j.wire.tags))
	copy(out, j.wire.tags)
	return out
}

// ProcessedBy returns the name (or id) of the worker that claimed or processed
// the job, or "" if the broker has not recorded one.
func (j *Job) ProcessedBy() string {
	if j == nil {
		return ""
	}
	if j.Raw != nil {
		return asString(j.Raw["processedBy"])
	}
	if j.wire != nil {
		return j.wire.processedBy
	}
	return ""
}

func (j *Job) stackTraceLimit() int {
	if j.Raw != nil {
		return asInt(j.Raw["stackTraceLimit"])
	}
	if j.wire != nil {
		return j.wire.stackTraceLimit
	}
	return 0
}

func (j *Job) maxAttemptsOrDefault(fallback int) int {
	if j.Raw != nil {
		return asIntDefault(j.Raw["maxAttempts"], fallback)
	}
	if j.wire != nil {
		if j.wire.hasNonNull(wjMaxAttempts) {
			return j.wire.maxAttempts
		}
		if j.wire.extra != nil {
			if raw, ok := j.wire.extra["maxAttempts"]; ok {
				return asIntDefault(raw, fallback)
			}
		}
	}
	return fallback
}

func (j *Job) customBackoffType() (string, bool) {
	if j.Raw != nil {
		return customBackoffType(j.Raw)
	}
	if j.wire != nil {
		return customBackoffTypeFromValue(j.wire.backoffConfig)
	}
	return "", false
}
