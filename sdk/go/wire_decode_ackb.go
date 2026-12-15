package bunqueue

import "fmt"

type ackBatchReply struct {
	hasData        bool
	dataNonMap     bool
	dataEmpty      bool
	unknownKey     bool
	hasIndices     bool
	indicesNil     bool
	indicesInvalid bool
	indices        []int
	hasIDs         bool
	idsNil         bool
	idsNotArray    bool
	idsHasNonStr   bool
	ids            []string
}

func (a *ackBatchReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	*a = ackBatchReply{}
	it, err := newRootMapIter(body, expectedReqID)
	if err != nil {
		return it.env, err
	}
	for {
		k, ok, err := it.next()
		if err != nil || !ok {
			return it.env, err
		}
		if string(k) != "data" {
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
			continue
		}
		if err := a.decodeData(&it.r); err != nil {
			return it.env, err
		}
	}
}

func (a *ackBatchReply) decodeData(r *mpReader) error {
	*a = ackBatchReply{}
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		return err
	}
	a.hasData = true
	m, ok, err := r.readMapHeader()
	if err != nil {
		return err
	}
	if !ok {
		a.dataNonMap = true
		return r.skipValue()
	}
	if m == 0 {
		a.dataEmpty = true
		return nil
	}
	for range m {
		dk, err := r.readKeyBytes()
		if err != nil {
			return err
		}
		switch string(dk) {
		case "ignoredIndices":
			if err := a.decodeIgnoredIndices(r); err != nil {
				return err
			}
		case "ignoredIds":
			if err := a.decodeIgnoredIDs(r); err != nil {
				return err
			}
		default:
			a.unknownKey = true
			if err := r.skipValue(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *ackBatchReply) decodeIgnoredIndices(r *mpReader) error {
	a.hasIndices, a.indicesNil, a.indicesInvalid, a.indices = true, false, false, nil
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		a.indicesNil = true
		return err
	}
	cnt, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		a.indicesInvalid = true
		return r.skipValue()
	}
	a.indices = make([]int, 0, cnt)
	for range cnt {
		v, ok, err := r.readInt64()
		if err != nil {
			return err
		}
		if !ok {
			a.indicesInvalid = true
			if err := r.skipValue(); err != nil {
				return err
			}
			continue
		}
		if v < 0 || v > maxBatchCommandItems {
			a.indicesInvalid = true
			continue
		}
		a.indices = append(a.indices, int(v))
	}
	return nil
}

func (a *ackBatchReply) decodeIgnoredIDs(r *mpReader) error {
	a.hasIDs, a.idsNil, a.idsNotArray, a.idsHasNonStr, a.ids = true, false, false, false, nil
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		a.idsNil = true
		return err
	}
	cnt, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		a.idsNotArray = true
		return r.skipValue()
	}
	a.ids = make([]string, cnt)
	for i := range cnt {
		s, ok, err := r.readString()
		if err != nil {
			return err
		}
		if !ok {
			a.idsHasNonStr = true
			if err := r.skipValue(); err != nil {
				return err
			}
			continue
		}
		a.ids[i] = s
	}
	return nil
}

// validate reproduces ackBatchIgnoredSet semantics with zero allocation on the
// common path where no items were ignored (returns nil slice when none ignored).
func (a *ackBatchReply) validate(batch []pendingAck) ([]bool, error) {
	if !a.hasData {
		return nil, nil
	}
	if a.dataNonMap || a.unknownKey {
		return nil, fmt.Errorf("invalid ACKB outcome response data")
	}
	if a.dataEmpty {
		return nil, nil
	}
	if a.hasIndices && !a.indicesNil {
		if a.indicesInvalid {
			return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
		}
		checkIDs := a.hasIDs && !a.idsNil
		if checkIDs && (a.idsNotArray || len(a.ids) != len(a.indices)) {
			return nil, fmt.Errorf("invalid ACKB ignoredIds response")
		}
		if len(a.indices) == 0 {
			return nil, nil
		}
		ignored := make([]bool, len(batch))
		for k, idx := range a.indices {
			if idx < 0 || idx >= len(batch) || ignored[idx] {
				return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
			}
			if checkIDs && (a.idsHasNonStr || batch[idx].id != a.ids[k]) {
				return nil, fmt.Errorf("mismatched ACKB ignored evidence")
			}
			ignored[idx] = true
		}
		return ignored, nil
	}
	if a.hasIDs && !a.idsNil {
		if a.idsNotArray || a.idsHasNonStr {
			return nil, fmt.Errorf("invalid ACKB ignoredIds response")
		}
		if len(a.ids) == 0 {
			return nil, nil
		}
		ignored := make([]bool, len(batch))
		seen := make(map[string]bool, len(a.ids))
		for _, idStr := range a.ids {
			if seen[idStr] {
				return nil, fmt.Errorf("invalid ACKB ignoredIds response")
			}
			seen[idStr] = true
			matchIdx := -1
			for i, item := range batch {
				if item.id == idStr {
					if matchIdx >= 0 {
						return nil, fmt.Errorf("invalid ACKB ignoredIndices response")
					}
					matchIdx = i
				}
			}
			if matchIdx < 0 {
				return nil, fmt.Errorf("mismatched ACKB ignored evidence")
			}
			ignored[matchIdx] = true
		}
		return ignored, nil
	}
	return nil, fmt.Errorf("invalid ACKB outcome response data")
}
