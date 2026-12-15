package bunqueue

import (
	"fmt"
	"math"
	"strconv"
)

func normalizeWeightOption(value any) (int64, error) {
	switch v := value.(type) {
	case int:
		v64 := int64(v)
		if v64 < 1 || v64 > maxSafeInt {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return v64, nil
	case int8:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case int16:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case int32:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case int64:
		if v < 1 || v > maxSafeInt {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return v, nil
	case uint:
		v64 := uint64(v)
		if v64 < 1 || v64 > uint64(maxSafeInt) {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v64), nil
	case uint8:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case uint16:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case uint32:
		if v < 1 {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case uint64:
		if v < 1 || v > uint64(maxSafeInt) {
			return 0, fmt.Errorf("weight must be a positive safe integer")
		}
		return int64(v), nil
	case float32:
		return normalizeFloatWeight(float64(v))
	case float64:
		return normalizeFloatWeight(v)
	default:
		return 0, fmt.Errorf("weight must be a positive safe integer")
	}
}

func normalizeFloatWeight(v float64) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) || v < 1 || v > float64(maxSafeInt) {
		return 0, fmt.Errorf("weight must be a positive safe integer")
	}
	return int64(v), nil
}

func parseJobWeight(value any) int64 {
	if value == nil {
		return 1
	}
	w, err := normalizeWeightOption(value)
	if err != nil || w <= 1 {
		return 1
	}
	return w
}

func normalizeGroupIDOption(value any) (string, error) {
	switch v := value.(type) {
	case string:
		return v, nil
	case int:
		return normalizeSafeInt64GroupID(int64(v))
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return normalizeSafeInt64GroupID(v)
	case uint:
		return normalizeSafeUint64GroupID(uint64(v))
	case uint8:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return normalizeSafeUint64GroupID(v)
	case float32:
		return normalizeFloatGroupID(float64(v))
	case float64:
		return normalizeFloatGroupID(v)
	default:
		return "", fmt.Errorf("groupId must be a string or safe integer")
	}
}

func normalizeSafeInt64GroupID(v int64) (string, error) {
	if v < -maxSafeInt || v > maxSafeInt {
		return "", fmt.Errorf("numeric groupId must be a safe integer")
	}
	return strconv.FormatInt(v, 10), nil
}

func normalizeSafeUint64GroupID(v uint64) (string, error) {
	if v > uint64(maxSafeInt) {
		return "", fmt.Errorf("numeric groupId must be a safe integer")
	}
	return strconv.FormatUint(v, 10), nil
}

func normalizeFloatGroupID(v float64) (string, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) || v < -float64(maxSafeInt) || v > float64(maxSafeInt) {
		return "", fmt.Errorf("numeric groupId must be a safe integer")
	}
	return strconv.FormatInt(int64(v), 10), nil
}

func validateAllowedKeys(m map[string]any, optionName string, allowed map[string]bool) error {
	for key, val := range m {
		if val == nil {
			continue
		}
		if !allowed[key] {
			return fmt.Errorf("unknown %s option: %s", optionName, key)
		}
	}
	return nil
}
