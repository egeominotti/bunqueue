package bunqueue

import (
	"fmt"
	"strings"
)

const (
	maxPullFilterTags      = 64
	maxPullFilterTagLength = 256
)

func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// normalizePullTags validates and deduplicates worker capability tags while
// preserving first-seen order and returning a defensive copy. Empty or nil
// input returns (nil, nil) so unfiltered pulls omit "tags" on the wire.
func normalizePullTags(tags []string) ([]string, error) {
	if len(tags) == 0 {
		return nil, nil
	}
	if len(tags) > maxPullFilterTags {
		return nil, fmt.Errorf("tags must contain at most %d entries", maxPullFilterTags)
	}
	seen := make(map[string]struct{}, len(tags))
	out := make([]string, 0, len(tags))
	for i, tag := range tags {
		tagLen := utf16Len(tag)
		if tagLen == 0 || tagLen > maxPullFilterTagLength {
			return nil, fmt.Errorf("tags[%d] must be 1..%d characters", i, maxPullFilterTagLength)
		}
		if strings.IndexByte(tag, 0) >= 0 {
			return nil, fmt.Errorf("tags[%d] must not contain NUL characters", i)
		}
		if _, dup := seen[tag]; dup {
			continue
		}
		seen[tag] = struct{}{}
		out = append(out, tag)
	}
	return out, nil
}

// Tags returns a defensive copy of the worker's required capability tags,
// or nil when the worker pulls without tag filtering.
func (w *Worker) Tags() []string {
	if w == nil || len(w.tags) == 0 {
		return nil
	}
	out := make([]string, len(w.tags))
	copy(out, w.tags)
	return out
}

func parseJobTags(value any) []string {
	if value == nil {
		return nil
	}
	switch v := value.(type) {
	case []string:
		if len(v) == 0 {
			return nil
		}
		out := make([]string, len(v))
		copy(out, v)
		return out
	case []any:
		if len(v) == 0 {
			return nil
		}
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		return nil
	}
}
