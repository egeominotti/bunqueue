package bunqueue

import (
	"fmt"
)

// JobOptions carries per-job options with the same names as the TypeScript
// client (attempts, jobId, deduplication, ...). Unknown keys error instead of
// being silently dropped (the "client drops a wire-supported field" class).
type JobOptions map[string]any

// GroupRateLimit configures a broker-enforced per-group rate window on pulls.
type GroupRateLimit struct {
	Max      int
	Duration int
}

// GroupPullOptions configures broker-side default per-group concurrency and rate limits.
type GroupPullOptions struct {
	Concurrency int
	Limit       *GroupRateLimit
}

func groupPullToWire(opts *GroupPullOptions) map[string]any {
	if opts == nil {
		return nil
	}
	out := map[string]any{}
	if opts.Concurrency != 0 {
		out["concurrency"] = opts.Concurrency
	}
	if opts.Limit != nil {
		out["limit"] = map[string]any{
			"max":      opts.Limit.Max,
			"duration": opts.Limit.Duration,
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

var optionPassthrough = map[string]bool{
	"jobId": true, "uniqueKey": true,
	"priority": true, "delay": true, "ttl": true, "timeout": true,
	"dependsOn": true, "parentId": true, "childrenIds": true, "tags": true,
	"groupId": true, "groupMaxSize": true, "lifo": true,
	"stallTimeout": true, "durable": true, "repeat": true, "stackTraceLimit": true,
	"keepLogs": true, "sizeLimit": true, "timestamp": true,
	"failParentOnFailure": true, "removeDependencyOnFailure": true,
	"ignoreDependencyOnFailure": true, "continueParentOnFailure": true,
}

var (
	dedupAllowedKeys    = map[string]bool{"id": true, "ttl": true, "extend": true, "replace": true}
	debounceAllowedKeys = map[string]bool{"id": true, "ttl": true}
	groupAllowedKeys    = map[string]bool{"id": true, "maxSize": true, "priority": true}
)

func applyDeduplicationOption(out map[string]any, value any) error {
	dedup, err := asOptionsMap(value, "deduplication")
	if err != nil {
		return err
	}
	if err := validateAllowedKeys(dedup, "deduplication", dedupAllowedKeys); err != nil {
		return err
	}
	if _, present := out["uniqueKey"]; !present {
		if id := dedup["id"]; id != nil {
			out["uniqueKey"] = id
		}
	}
	var fields map[string]any
	for _, k := range [3]string{"ttl", "extend", "replace"} {
		if v := dedup[k]; v != nil {
			if fields == nil {
				fields = make(map[string]any, 3)
			}
			fields[k] = v
		}
	}
	if len(fields) > 0 {
		out["dedup"] = fields
	}
	return nil
}

// optionsToWire maps SDK option names to the wire PUSH field set (parity with
// the reference client's buildPushPayload).
func optionsToWire(opts JobOptions) (map[string]any, error) {
	if len(opts) == 0 {
		return nil, nil
	}
	out := make(map[string]any, len(opts))
	var groupRaw any
	for key, value := range opts {
		if value == nil {
			continue
		}
		switch {
		case key == "attempts":
			out["maxAttempts"] = value
		case key == "weight":
			weight, err := normalizeWeightOption(value)
			if err != nil {
				return nil, err
			}
			if weight > 1 {
				out["weight"] = weight
			}
		case key == "groupId":
			normalized, err := normalizeGroupIDOption(value)
			if err != nil {
				return nil, err
			}
			out["groupId"] = normalized
		case key == "group":
			groupRaw = value
		case key == "backoff":
			wireVal, ok, err := backoffOptionToWire(value)
			if err != nil {
				return nil, err
			}
			if ok {
				out["backoff"] = wireVal
			}
		case key == "removeOnComplete" || key == "removeOnFail":
			wireVal, ok, err := keepJobsOptionToWire(value, key)
			if err != nil {
				return nil, err
			}
			if ok {
				out[key] = wireVal
			}
		case optionPassthrough[key]:
			out[key] = value
		case key == "deduplication":
			if err := applyDeduplicationOption(out, value); err != nil {
				return nil, err
			}
		case key == "debounce":
			debounce, err := asOptionsMap(value, "debounce")
			if err != nil {
				return nil, err
			}
			if err := validateAllowedKeys(debounce, "debounce", debounceAllowedKeys); err != nil {
				return nil, err
			}
			if id := debounce["id"]; id != nil {
				out["debounceId"] = id
			}
			if ttl := debounce["ttl"]; ttl != nil {
				out["debounceTtl"] = ttl
			}
		default:
			return nil, fmt.Errorf("unknown job option: %s", key)
		}
	}
	if groupRaw != nil {
		group, err := asOptionsMap(groupRaw, "group")
		if err != nil {
			return nil, err
		}
		if err := validateAllowedKeys(group, "group", groupAllowedKeys); err != nil {
			return nil, err
		}
		if id := group["id"]; id != nil {
			normalized, err := normalizeGroupIDOption(id)
			if err != nil {
				return nil, err
			}
			out["groupId"] = normalized
		}
		if maxSize := group["maxSize"]; maxSize != nil {
			out["groupMaxSize"] = maxSize
		}
		if priority := group["priority"]; priority != nil {
			out["priority"] = priority
		}
	}
	return out, nil
}

// applySchedulerJobOpts validates scheduler template.Opts and writes supported
// top-level fields (priority, uniqueKey, dedup) plus CronJobOptions into command.
func applySchedulerJobOpts(command map[string]any, jobOpts JobOptions) error {
	if len(jobOpts) == 0 {
		return nil
	}
	cronOpts := map[string]any{}
	var dedupRaw any
	for key, value := range jobOpts {
		if value == nil {
			continue
		}
		switch key {
		case "priority":
			command["priority"] = value
		case "uniqueKey":
			command["uniqueKey"] = value
		case "deduplication":
			dedupRaw = value
		case "attempts":
			cronOpts["maxAttempts"] = value
		case "backoff":
			wireVal, ok, err := backoffOptionToWire(value)
			if err != nil {
				return err
			}
			if ok {
				cronOpts[key] = wireVal
			}
		case "timeout", "delay", "stallTimeout":
			cronOpts[key] = value
		case "removeOnComplete", "removeOnFail":
			wireVal, ok, err := keepJobsOptionToWire(value, key)
			if err != nil {
				return err
			}
			if ok {
				cronOpts[key] = wireVal
			}
		default:
			return fmt.Errorf("unsupported scheduler job option: %s", key)
		}
	}
	if dedupRaw != nil {
		if err := applyDeduplicationOption(command, dedupRaw); err != nil {
			return err
		}
	}
	if len(cronOpts) > 0 {
		command["jobOptions"] = cronOpts
	}
	return nil
}
