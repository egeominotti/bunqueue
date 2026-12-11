package bunqueue

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"

	"github.com/vmihailenco/msgpack/v5"
)

// KeepJobs configures age- and count-based retention for finished jobs.
// Nil fields are omitted on the wire.
//   - Age: maximum age in seconds (non-negative finite float64).
//   - Count: maximum number of finished jobs to keep (integer >= -1; 0 removes
//     immediately, -1 keeps all).
//   - Limit: maximum number of jobs to prune per cleanup pass (integer >= 1;
//     server default 1000).
type KeepJobs struct {
	Age   *float64 `json:"age,omitempty" msgpack:"age,omitempty"`
	Count *int     `json:"count,omitempty" msgpack:"count,omitempty"`
	Limit *int     `json:"limit,omitempty" msgpack:"limit,omitempty"`
}

type keepJobsKind uint8

const (
	keepJobsKindUnset keepJobsKind = iota
	keepJobsKindBool
	keepJobsKindCount
	keepJobsKindSpec
)

// KeepJobsPolicy represents a BullMQ-compatible retention policy for
// removeOnComplete or removeOnFail: a boolean, a count shorthand (integer >= -1),
// or a KeepJobs object ({Age, Count, Limit}).
//
// Construct values with KeepJobsBool, KeepJobsCount, or KeepJobsSpec.
type KeepJobsPolicy struct {
	kind  keepJobsKind
	flag  bool
	count int
	spec  KeepJobs
}

// KeepJobsBool builds a boolean retention policy (true removes immediately,
// false keeps all finished jobs).
func KeepJobsBool(remove bool) *KeepJobsPolicy {
	return &KeepJobsPolicy{kind: keepJobsKindBool, flag: remove}
}

// KeepJobsCount builds a count-shorthand retention policy (integer >= -1;
// 0 removes immediately, -1 keeps all, N > 0 keeps at most the newest N jobs).
func KeepJobsCount(count int) *KeepJobsPolicy {
	return &KeepJobsPolicy{kind: keepJobsKindCount, count: count}
}

// KeepJobsSpec builds an object retention policy from a KeepJobs spec,
// cloning its pointer fields so later caller mutations have no effect.
func KeepJobsSpec(spec KeepJobs) *KeepJobsPolicy {
	return &KeepJobsPolicy{kind: keepJobsKindSpec, spec: cloneKeepJobs(spec)}
}

func cloneKeepJobs(spec KeepJobs) KeepJobs {
	var out KeepJobs
	if spec.Age != nil {
		v := *spec.Age
		out.Age = &v
	}
	if spec.Count != nil {
		v := *spec.Count
		out.Count = &v
	}
	if spec.Limit != nil {
		v := *spec.Limit
		out.Limit = &v
	}
	return out
}

// Clone returns a deep copy of the policy, or nil when p is nil.
func (p *KeepJobsPolicy) Clone() *KeepJobsPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	if cp.kind == keepJobsKindSpec {
		cp.spec = cloneKeepJobs(p.spec)
	}
	return &cp
}

// Bool returns the boolean value when p is a boolean policy.
func (p *KeepJobsPolicy) Bool() (bool, bool) {
	if p == nil || p.kind != keepJobsKindBool {
		return false, false
	}
	return p.flag, true
}

// Count returns the count shorthand when p is a count policy.
func (p *KeepJobsPolicy) Count() (int, bool) {
	if p == nil || p.kind != keepJobsKindCount {
		return 0, false
	}
	return p.count, true
}

// Spec returns a defensive copy of the KeepJobs spec when p is an object policy.
func (p *KeepJobsPolicy) Spec() (KeepJobs, bool) {
	if p == nil || p.kind != keepJobsKindSpec {
		return KeepJobs{}, false
	}
	return cloneKeepJobs(p.spec), true
}

// IsActive reports whether the policy actively configures retention on the wire
// (anything other than nil, unset, false, or negative count shorthand).
func (p *KeepJobsPolicy) IsActive() bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case keepJobsKindBool:
		return p.flag
	case keepJobsKindCount:
		return p.count >= 0
	case keepJobsKindSpec:
		return true
	default:
		return false
	}
}

// Validate checks that the policy conforms to bunqueue retention constraints.
func (p *KeepJobsPolicy) Validate() error {
	return validateKeepJobsPolicy(p, "keepJobs")
}

func validateKeepJobsPolicy(p *KeepJobsPolicy, field string) error {
	if p == nil || p.kind == keepJobsKindUnset || p.kind == keepJobsKindBool {
		return nil
	}
	switch p.kind {
	case keepJobsKindCount:
		v64 := int64(p.count)
		if v64 < -1 || v64 > maxSafeInt {
			return fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
		}
		return nil
	case keepJobsKindSpec:
		if p.spec.Age != nil {
			age := *p.spec.Age
			if math.IsNaN(age) || math.IsInf(age, 0) || age < 0 {
				return fmt.Errorf("%s.age must be a non-negative finite number of seconds", field)
			}
		}
		if p.spec.Count != nil {
			c64 := int64(*p.spec.Count)
			if c64 < -1 || c64 > maxSafeInt {
				return fmt.Errorf("%s.count must be an integer >= -1", field)
			}
		}
		if p.spec.Limit != nil {
			l64 := int64(*p.spec.Limit)
			if l64 < 1 || l64 > maxSafeInt {
				return fmt.Errorf("%s.limit must be an integer >= 1", field)
			}
		}
		return nil
	default:
		return fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
	}
}

func (p KeepJobsPolicy) wireValue(field string) (any, error) {
	if err := validateKeepJobsPolicy(&p, field); err != nil {
		return nil, err
	}
	switch p.kind {
	case keepJobsKindUnset:
		return nil, nil
	case keepJobsKindBool:
		return p.flag, nil
	case keepJobsKindCount:
		return int64(p.count), nil
	case keepJobsKindSpec:
		out := make(map[string]any, 3)
		if p.spec.Age != nil {
			age := *p.spec.Age
			if age == 0 {
				age = 0 // normalize -0.0
			}
			out["age"] = age
		}
		if p.spec.Count != nil {
			out["count"] = int64(*p.spec.Count)
		}
		if p.spec.Limit != nil {
			out["limit"] = int64(*p.spec.Limit)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
	}
}

// MarshalJSON encodes the policy as a JSON boolean, integer, or object
// omitting nil fields.
func (p KeepJobsPolicy) MarshalJSON() ([]byte, error) {
	wireVal, err := p.wireValue("keepJobs")
	if err != nil {
		return nil, err
	}
	if wireVal == nil {
		return []byte("null"), nil
	}
	return json.Marshal(wireVal)
}

// UnmarshalJSON decodes a JSON boolean, integer >= -1, object, or null into p.
func (p *KeepJobsPolicy) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		*p = KeepJobsPolicy{}
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	parsed, err := parseKeepJobsPolicy(raw, "keepJobs")
	if err != nil {
		return err
	}
	if parsed == nil {
		*p = KeepJobsPolicy{}
		return nil
	}
	*p = *parsed
	return nil
}

// MarshalMsgpack encodes the policy as a compact MessagePack boolean, integer,
// or map omitting nil fields.
func (p KeepJobsPolicy) MarshalMsgpack() ([]byte, error) {
	wireVal, err := p.wireValue("keepJobs")
	if err != nil {
		return nil, err
	}
	return encodeFrame(wireVal)
}

// UnmarshalMsgpack decodes a MessagePack boolean, integer >= -1, map, or nil into p.
func (p *KeepJobsPolicy) UnmarshalMsgpack(data []byte) error {
	var raw any
	if err := msgpack.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw == nil {
		*p = KeepJobsPolicy{}
		return nil
	}
	parsed, err := parseKeepJobsPolicy(raw, "keepJobs")
	if err != nil {
		return err
	}
	if parsed == nil {
		*p = KeepJobsPolicy{}
		return nil
	}
	*p = *parsed
	return nil
}
