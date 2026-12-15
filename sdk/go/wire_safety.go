package bunqueue

import (
	"fmt"
	"reflect"
	"time"
	"unsafe"
)

type jsSafeVisit struct {
	kind   reflect.Kind
	typ    reflect.Type
	ptr    uintptr
	length int
}

var (
	timeType         = reflect.TypeOf(time.Time{})
	sliceAnyType     = reflect.TypeOf(([]any)(nil))
	mapStringAnyType = reflect.TypeOf((map[string]any)(nil))
)

// jsSafe is the BigInt-killer guard. It also rejects cyclic graphs, excessive
// nesting depth, and maps with non-string keys, none of which the JavaScript
// wire object can represent safely.
func jsSafe(value any) (any, error) {
	var stackBuf [32]jsSafeVisit
	out, _, err := jsSafeFast(value, stackBuf[:0], 0)
	return out, err
}

func jsSafeFast(value any, visiting []jsSafeVisit, depth int) (any, bool, error) {
	if value == nil {
		return nil, false, nil
	}
	switch v := value.(type) {
	case bool, string, float64, float32:
		return value, false, nil
	case int64:
		if v < int32Min || v > int32Max {
			return float64(v), true, nil
		}
		return value, false, nil
	case int:
		if int64(v) < int32Min || int64(v) > int32Max {
			return float64(v), true, nil
		}
		return value, false, nil
	case int32, int16, int8, uint16, uint8:
		return value, false, nil
	case uint64:
		if v > int32Max {
			return float64(v), true, nil
		}
		return value, false, nil
	case uint:
		if uint64(v) > int32Max {
			return float64(v), true, nil
		}
		return value, false, nil
	case uint32:
		if uint64(v) > int32Max {
			return float64(v), true, nil
		}
		return value, false, nil
	case uintptr:
		return jsSafeUint64(uint64(v)), true, nil
	case []byte:
		if v == nil {
			return nil, true, nil
		}
		return value, false, nil
	case []string:
		if v == nil {
			return nil, true, nil
		}
		if depth+1 > maxMsgpackDepth {
			return nil, false, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
		}
		return value, false, nil
	case time.Time:
		return float64(v.UnixMilli()), true, nil
	case KeepJobsPolicy:
		wireVal, err := v.wireValue("keepJobs")
		if err != nil {
			return nil, false, err
		}
		out, _, err := jsSafeFast(wireVal, visiting, depth)
		return out, true, err
	case *KeepJobsPolicy:
		if v == nil {
			return nil, true, nil
		}
		wireVal, err := v.wireValue("keepJobs")
		if err != nil {
			return nil, false, err
		}
		out, _, err := jsSafeFast(wireVal, visiting, depth)
		return out, true, err
	case BackoffOptions:
		wireVal, err := v.wireValue()
		if err != nil {
			return nil, false, err
		}
		out, _, err := jsSafeFast(wireVal, visiting, depth)
		return out, true, err
	case *BackoffOptions:
		if v == nil {
			return nil, true, nil
		}
		wireVal, err := v.wireValue()
		if err != nil {
			return nil, false, err
		}
		out, _, err := jsSafeFast(wireVal, visiting, depth)
		return out, true, err
	case []any:
		return jsSafeSliceAny(value, v, visiting, depth)
	case map[string]any:
		return jsSafeMapStringAny(value, v, visiting, depth)
	default:
		safe, err := jsSafeValue(reflect.ValueOf(value), visiting, depth)
		return safe, true, err
	}
}

func jsSafeSliceAny(orig any, s []any, visiting []jsSafeVisit, depth int) (any, bool, error) {
	if s == nil {
		return nil, true, nil
	}
	if depth+1 > maxMsgpackDepth {
		return nil, false, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	if len(s) == 0 {
		return orig, false, nil
	}
	visit := jsSafeVisit{
		kind:   reflect.Slice,
		typ:    sliceAnyType,
		ptr:    uintptr(unsafe.Pointer(unsafe.SliceData(s))),
		length: len(s),
	}
	if hasJsSafeVisit(visiting, visit) {
		return nil, false, fmt.Errorf("cyclic value of type %s is unsupported", sliceAnyType)
	}
	nextVisiting := append(visiting, visit)
	var out []any
	for i, elem := range s {
		safeElem, changed, err := jsSafeFast(elem, nextVisiting, depth+1)
		if err != nil {
			return nil, false, err
		}
		if out == nil && changed {
			out = make([]any, len(s))
			copy(out[:i], s[:i])
		}
		if out != nil {
			out[i] = safeElem
		}
	}
	if out == nil {
		return orig, false, nil
	}
	return out, true, nil
}

func jsSafeMapStringAny(orig any, m map[string]any, visiting []jsSafeVisit, depth int) (any, bool, error) {
	if m == nil {
		return nil, true, nil
	}
	if depth+1 > maxMsgpackDepth {
		return nil, false, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	if len(m) == 0 {
		return orig, false, nil
	}
	visit := jsSafeVisit{
		kind: reflect.Map,
		typ:  mapStringAnyType,
		ptr:  *(*uintptr)(unsafe.Pointer(&m)),
	}
	if hasJsSafeVisit(visiting, visit) {
		return nil, false, fmt.Errorf("cyclic value of type %s is unsupported", mapStringAnyType)
	}
	nextVisiting := append(visiting, visit)
	var out map[string]any
	for key, elem := range m {
		safeElem, changed, err := jsSafeFast(elem, nextVisiting, depth+1)
		if err != nil {
			return nil, false, err
		}
		if changed {
			if out == nil {
				out = make(map[string]any, len(m))
				for origK, origV := range m {
					out[origK] = origV
				}
			}
			out[key] = safeElem
		}
	}
	if out == nil {
		return orig, false, nil
	}
	return out, true, nil
}

func hasJsSafeVisit(visiting []jsSafeVisit, target jsSafeVisit) bool {
	for i := range visiting {
		if visiting[i] == target {
			return true
		}
	}
	return false
}

func jsSafeInt64(value int64) any {
	if value < int32Min || value > int32Max {
		return float64(value)
	}
	return value
}

func jsSafeUint64(value uint64) any {
	if value > int32Max {
		return float64(value)
	}
	return value
}
