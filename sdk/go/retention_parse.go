package bunqueue

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

var keepJobsAllowedKeys = map[string]bool{
	"age":   true,
	"count": true,
	"limit": true,
}

func keepJobsOptionToWire(value any, field string) (any, bool, error) {
	if value == nil {
		return nil, false, nil
	}
	policy, err := parseKeepJobsPolicy(value, field)
	if err != nil {
		return nil, false, err
	}
	if policy == nil || policy.kind == keepJobsKindUnset {
		return nil, false, nil
	}
	wireVal, err := policy.wireValue(field)
	if err != nil {
		return nil, false, err
	}
	return wireVal, true, nil
}

func parseKeepJobsPolicy(value any, field string) (*KeepJobsPolicy, error) {
	if value == nil {
		return nil, nil
	}
	switch v := value.(type) {
	case bool:
		return KeepJobsBool(v), nil
	case KeepJobsPolicy:
		if err := validateKeepJobsPolicy(&v, field); err != nil {
			return nil, err
		}
		if v.kind == keepJobsKindUnset {
			return nil, nil
		}
		return v.Clone(), nil
	case *KeepJobsPolicy:
		if v == nil {
			return nil, nil
		}
		if err := validateKeepJobsPolicy(v, field); err != nil {
			return nil, err
		}
		if v.kind == keepJobsKindUnset {
			return nil, nil
		}
		return v.Clone(), nil
	case KeepJobs:
		p := KeepJobsSpec(v)
		if err := validateKeepJobsPolicy(p, field); err != nil {
			return nil, err
		}
		return p, nil
	case *KeepJobs:
		if v == nil {
			return nil, nil
		}
		p := KeepJobsSpec(*v)
		if err := validateKeepJobsPolicy(p, field); err != nil {
			return nil, err
		}
		return p, nil
	case map[string]any:
		return parseKeepJobsMap(v, field)
	case JobOptions:
		return parseKeepJobsMap(map[string]any(v), field)
	default:
		n, ok := parseKeepJobsSafeInt(value, -1)
		if !ok {
			return nil, fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
		}
		return KeepJobsCount(n), nil
	}
}

func parseKeepJobsMap(m map[string]any, field string) (*KeepJobsPolicy, error) {
	if m == nil {
		return nil, nil
	}
	if err := validateAllowedKeys(m, field, keepJobsAllowedKeys); err != nil {
		return nil, err
	}
	var spec KeepJobs
	if rawAge, ok := m["age"]; ok && rawAge != nil {
		age, valid := parseKeepJobsAge(rawAge)
		if !valid {
			return nil, fmt.Errorf("%s.age must be a non-negative finite number of seconds", field)
		}
		spec.Age = &age
	}
	if rawCount, ok := m["count"]; ok && rawCount != nil {
		count, valid := parseKeepJobsSafeInt(rawCount, -1)
		if !valid {
			return nil, fmt.Errorf("%s.count must be an integer >= -1", field)
		}
		spec.Count = &count
	}
	if rawLimit, ok := m["limit"]; ok && rawLimit != nil {
		limit, valid := parseKeepJobsSafeInt(rawLimit, 1)
		if !valid {
			return nil, fmt.Errorf("%s.limit must be an integer >= 1", field)
		}
		spec.Limit = &limit
	}
	return KeepJobsSpec(spec), nil
}

func parseKeepJobsAge(value any) (float64, bool) {
	var age float64
	switch v := value.(type) {
	case float64:
		age = v
	case float32:
		age = float64(v)
	case int:
		age = float64(v)
	case int8:
		age = float64(v)
	case int16:
		age = float64(v)
	case int32:
		age = float64(v)
	case int64:
		age = float64(v)
	case uint:
		age = float64(v)
	case uint8:
		age = float64(v)
	case uint16:
		age = float64(v)
	case uint32:
		age = float64(v)
	case uint64:
		age = float64(v)
	case json.Number:
		parsed, err := v.Float64()
		if err != nil {
			return 0, false
		}
		age = parsed
	default:
		return 0, false
	}
	if math.IsNaN(age) || math.IsInf(age, 0) || age < 0 {
		return 0, false
	}
	if age == 0 {
		age = 0
	}
	return age, true
}

func parseKeepJobsSafeInt(value any, minVal int64) (int, bool) {
	var v64 int64
	switch v := value.(type) {
	case int:
		v64 = int64(v)
	case int8:
		v64 = int64(v)
	case int16:
		v64 = int64(v)
	case int32:
		v64 = int64(v)
	case int64:
		v64 = v
	case uint:
		u := uint64(v)
		if u > uint64(maxSafeInt) {
			return 0, false
		}
		v64 = int64(u)
	case uint8:
		v64 = int64(v)
	case uint16:
		v64 = int64(v)
	case uint32:
		v64 = int64(v)
	case uint64:
		if v > uint64(maxSafeInt) {
			return 0, false
		}
		v64 = int64(v)
	case float32:
		return parseKeepJobsFloatInt(float64(v), minVal)
	case float64:
		return parseKeepJobsFloatInt(v, minVal)
	case json.Number:
		if parsed, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			v64 = parsed
		} else {
			f, fErr := v.Float64()
			if fErr != nil {
				return 0, false
			}
			return parseKeepJobsFloatInt(f, minVal)
		}
	default:
		return 0, false
	}
	if v64 < minVal || v64 > maxSafeInt || v64 > int64(math.MaxInt) {
		return 0, false
	}
	return int(v64), true
}

func parseKeepJobsFloatInt(v float64, minVal int64) (int, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) {
		return 0, false
	}
	if v < float64(minVal) || v > float64(maxSafeInt) {
		return 0, false
	}
	v64 := int64(v)
	if v64 > int64(math.MaxInt) {
		return 0, false
	}
	return int(v64), true
}

type workerRetention struct {
	removeOnComplete     *KeepJobsPolicy
	removeOnFail         *KeepJobsPolicy
	removeOnCompleteWire any
	removeOnFailWire     any
	err                  error
}

func initWorkerRetention(complete, fail *KeepJobsPolicy) workerRetention {
	var r workerRetention
	if err := validateKeepJobsPolicy(complete, "removeOnComplete"); err != nil {
		r.err = fmt.Errorf("Worker: %w", err)
		return r
	}
	if err := validateKeepJobsPolicy(fail, "removeOnFail"); err != nil {
		r.err = fmt.Errorf("Worker: %w", err)
		return r
	}
	if complete != nil && complete.kind != keepJobsKindUnset {
		r.removeOnComplete = complete.Clone()
		if r.removeOnComplete.IsActive() {
			r.removeOnCompleteWire, _ = r.removeOnComplete.wireValue("removeOnComplete")
		}
	}
	if fail != nil && fail.kind != keepJobsKindUnset {
		r.removeOnFail = fail.Clone()
		if r.removeOnFail.IsActive() {
			r.removeOnFailWire, _ = r.removeOnFail.wireValue("removeOnFail")
		}
	}
	return r
}

// RemoveOnComplete returns a defensive copy of the worker's completed-job
// retention policy, or nil when unset or invalid.
func (w *Worker) RemoveOnComplete() *KeepJobsPolicy {
	if w == nil || w.retention.removeOnComplete == nil {
		return nil
	}
	return w.retention.removeOnComplete.Clone()
}

// RemoveOnFail returns a defensive copy of the worker's failed-job
// retention policy, or nil when unset or invalid.
func (w *Worker) RemoveOnFail() *KeepJobsPolicy {
	if w == nil || w.retention.removeOnFail == nil {
		return nil
	}
	return w.retention.removeOnFail.Clone()
}
