package main

import (
	"fmt"
	"math"

	bunqueue "github.com/egeominotti/bunqueue/sdk/go"
)

const jsMaxSafeInt = 9007199254740991.0

func parseKeepJobs(raw any, field string) (*bunqueue.KeepJobsPolicy, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case bool:
		return bunqueue.KeepJobsBool(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) || v < -jsMaxSafeInt || v > jsMaxSafeInt {
			return nil, fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
		}
		return bunqueue.KeepJobsCount(int(v)), nil
	case map[string]any:
		var spec bunqueue.KeepJobs
		for key, val := range v {
			if val == nil {
				continue
			}
			switch key {
			case "age":
				f, ok := val.(float64)
				if !ok {
					return nil, fmt.Errorf("%s.age must be a non-negative finite number of seconds", field)
				}
				age := f
				spec.Age = &age
			case "count":
				f, ok := val.(float64)
				if !ok || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f < -jsMaxSafeInt || f > jsMaxSafeInt {
					return nil, fmt.Errorf("%s.count must be an integer >= -1", field)
				}
				c := int(f)
				spec.Count = &c
			case "limit":
				f, ok := val.(float64)
				if !ok || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f < -jsMaxSafeInt || f > jsMaxSafeInt {
					return nil, fmt.Errorf("%s.limit must be an integer >= 1", field)
				}
				l := int(f)
				spec.Limit = &l
			default:
				return nil, fmt.Errorf("unknown %s option: %s", field, key)
			}
		}
		return bunqueue.KeepJobsSpec(spec), nil
	default:
		return nil, fmt.Errorf("%s must be a boolean, integer >= -1, or { age?, count?, limit? } object", field)
	}
}

func toOpts(raw map[string]any) (bunqueue.JobOptions, error) {
	if raw == nil {
		return nil, nil
	}
	opts := make(bunqueue.JobOptions, len(raw))
	for key, value := range raw {
		if (key == "removeOnComplete" || key == "removeOnFail") && value != nil {
			policy, err := parseKeepJobs(value, key)
			if err != nil {
				return nil, err
			}
			opts[key] = policy
			continue
		}
		opts[key] = value
	}
	return opts, nil
}

func toOptsWithWeight(raw map[string]any, container map[string]any) (bunqueue.JobOptions, error) {
	opts, err := toOpts(raw)
	if err != nil {
		return nil, err
	}
	weight, hasTopWeight := container["weight"]
	if !hasTopWeight {
		return opts, nil
	}
	if opts != nil {
		if _, hasOptWeight := opts["weight"]; hasOptWeight {
			return opts, nil
		}
	}
	if opts == nil {
		opts = make(bunqueue.JobOptions, 1)
	}
	opts["weight"] = weight
	return opts, nil
}
