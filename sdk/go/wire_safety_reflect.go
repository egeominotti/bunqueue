package bunqueue

import (
	"fmt"
	"reflect"
	"strings"
	"time"
)

func jsSafeValue(value reflect.Value, visiting []jsSafeVisit, depth int) (any, error) {
	if !value.IsValid() {
		return nil, nil
	}
	if value.Kind() == reflect.Interface {
		if value.IsNil() {
			return nil, nil
		}
		if value.CanInterface() {
			out, _, err := jsSafeFast(value.Interface(), visiting, depth)
			return out, err
		}
		return jsSafeValue(value.Elem(), visiting, depth)
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return nil, nil
		}
		if depth+1 > maxMsgpackDepth {
			return nil, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
		}
		nextVisiting, err := appendJsSafeVisit(value, visiting)
		if err != nil {
			return nil, err
		}
		return jsSafeValue(value.Elem(), nextVisiting, depth+1)
	}
	if value.Type() == timeType {
		if !value.CanInterface() {
			return nil, fmt.Errorf("cannot encode inaccessible time.Time")
		}
		return float64(value.Interface().(time.Time).UnixMilli()), nil
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return jsSafeInt64(value.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return jsSafeUint64(value.Uint()), nil
	case reflect.Map:
		return jsSafeReflectMap(value, visiting, depth)
	case reflect.Slice:
		if value.IsNil() {
			return nil, nil
		}
		if value.Type().Elem().Kind() == reflect.Uint8 {
			if !value.CanInterface() {
				return nil, fmt.Errorf("cannot encode inaccessible byte slice")
			}
			return value.Interface(), nil
		}
		if depth+1 > maxMsgpackDepth {
			return nil, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
		}
		if value.Len() == 0 {
			return []any{}, nil
		}
		nextVisiting, err := appendJsSafeVisit(value, visiting)
		if err != nil {
			return nil, err
		}
		return jsSafeSequence(value, nextVisiting, depth+1)
	case reflect.Array:
		if depth+1 > maxMsgpackDepth {
			return nil, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
		}
		return jsSafeSequence(value, visiting, depth+1)
	case reflect.Struct:
		return jsSafeStruct(value, visiting, depth)
	default:
		if !value.CanInterface() {
			return nil, fmt.Errorf("cannot encode inaccessible %s", value.Type())
		}
		return value.Interface(), nil
	}
}

func jsSafeReflectMap(value reflect.Value, visiting []jsSafeVisit, depth int) (any, error) {
	if value.IsNil() {
		return nil, nil
	}
	if depth+1 > maxMsgpackDepth {
		return nil, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	if value.Type().Key().Kind() != reflect.String {
		return nil, fmt.Errorf("map key type %s is unsupported; wire maps require strings", value.Type().Key())
	}
	nextVisiting, err := appendJsSafeVisit(value, visiting)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, value.Len())
	iter := value.MapRange()
	for iter.Next() {
		safe, err := jsSafeValue(iter.Value(), nextVisiting, depth+1)
		if err != nil {
			return nil, err
		}
		out[iter.Key().String()] = safe
	}
	return out, nil
}

func jsSafeSequence(value reflect.Value, visiting []jsSafeVisit, depth int) ([]any, error) {
	out := make([]any, value.Len())
	for i := range value.Len() {
		safe, err := jsSafeValue(value.Index(i), visiting, depth)
		if err != nil {
			return nil, err
		}
		out[i] = safe
	}
	return out, nil
}

func jsSafeStruct(value reflect.Value, visiting []jsSafeVisit, depth int) (map[string]any, error) {
	if depth+1 > maxMsgpackDepth {
		return nil, fmt.Errorf("value nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	out := make(map[string]any, value.NumField())
	typ := value.Type()
	for i := range value.NumField() {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue
		}
		tag := strings.Split(field.Tag.Get("msgpack"), ",")
		if tag[0] == "-" {
			continue
		}
		name := field.Name
		if tag[0] != "" {
			name = tag[0]
		}
		if slicesContain(tag[1:], "omitempty") && value.Field(i).IsZero() {
			continue
		}
		safe, err := jsSafeValue(value.Field(i), visiting, depth+1)
		if err != nil {
			return nil, err
		}
		if slicesContain(tag[1:], "inline") {
			if inline, ok := safe.(map[string]any); ok {
				for key, item := range inline {
					out[key] = item
				}
				continue
			}
		}
		out[name] = safe
	}
	return out, nil
}

func appendJsSafeVisit(value reflect.Value, visiting []jsSafeVisit) ([]jsSafeVisit, error) {
	visit := jsSafeVisit{kind: value.Kind(), typ: value.Type(), ptr: value.Pointer()}
	if value.Kind() == reflect.Slice {
		visit.length = value.Len()
	}
	if hasJsSafeVisit(visiting, visit) {
		return nil, fmt.Errorf("cyclic value of type %s is unsupported", value.Type())
	}
	return append(visiting, visit), nil
}

func slicesContain(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
