package bunqueue

import "fmt"

type rootMapIter struct {
	r             mpReader
	rem           int
	expectedReqID string
	env           frameEnvelope
}

func newRootMapIter(body []byte, expectedReqID string) (rootMapIter, error) {
	it := rootMapIter{r: mpReader{buf: body}, expectedReqID: expectedReqID}
	n, ok, err := it.r.readMapHeader()
	if err != nil || !ok {
		return it, fmt.Errorf("expected response map")
	}
	it.rem = n
	return it, nil
}

func (it *rootMapIter) next() ([]byte, bool, error) {
	for it.rem > 0 {
		it.rem--
		k, err := it.r.readKeyBytes()
		if err != nil {
			return nil, false, err
		}
		if handled, err := it.r.decodeEnvelopeField(&it.env, k, it.expectedReqID); err != nil {
			return nil, false, err
		} else if handled {
			continue
		}
		return k, true, nil
	}
	return nil, false, nil
}

type pushReply struct {
	id string
}

func (p *pushReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	*p = pushReply{}
	it, err := newRootMapIter(body, expectedReqID)
	if err != nil {
		return it.env, err
	}
	for {
		k, ok, err := it.next()
		if err != nil || !ok {
			return it.env, err
		}
		if string(k) == "id" {
			if p.id, err = it.r.readIDString(); err != nil {
				return it.env, err
			}
		} else if err := it.r.skipValue(); err != nil {
			return it.env, err
		}
	}
}

type pushBatchReply struct {
	ids        []string
	hasIDs     bool
	invalidIDs bool
	emptyID    bool
}

func (p *pushBatchReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	*p = pushBatchReply{}
	it, err := newRootMapIter(body, expectedReqID)
	if err != nil {
		return it.env, err
	}
	for {
		k, ok, err := it.next()
		if err != nil || !ok {
			return it.env, err
		}
		if string(k) != "ids" {
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
			continue
		}
		p.hasIDs, p.invalidIDs, p.emptyID, p.ids = false, false, false, nil
		m, ok, err := it.r.readArrayHeader()
		if err != nil {
			return it.env, err
		}
		if !ok {
			p.invalidIDs = true
			if err := it.r.skipValue(); err != nil {
				return it.env, err
			}
			continue
		}
		p.hasIDs = true
		p.ids = make([]string, 0, m)
		for range m {
			id, err := it.r.readIDString()
			if err != nil {
				return it.env, err
			}
			if id == "" {
				p.emptyID = true
			} else {
				p.ids = append(p.ids, id)
			}
		}
	}
}

type terminalOutcomeReply struct {
	applied bool
	err     error
}

func (t *terminalOutcomeReply) decode(body []byte, expectedReqID string) (frameEnvelope, error) {
	*t = terminalOutcomeReply{applied: true}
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
		if err := t.decodeData(&it.r); err != nil {
			return it.env, err
		}
	}
}

func (t *terminalOutcomeReply) decodeData(r *mpReader) error {
	t.applied, t.err = true, nil
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		return err
	}
	m, ok, err := r.readMapHeader()
	if err != nil {
		return err
	}
	if !ok {
		t.applied, t.err = false, fmt.Errorf("invalid terminal outcome response data")
		return r.skipValue()
	}
	var hasApplied, appliedVal bool
	var reason string
	for range m {
		dk, err := r.readKeyBytes()
		if err != nil {
			return err
		}
		switch string(dk) {
		case "applied":
			if b, ok, err := r.readBool(); err != nil {
				return err
			} else if ok {
				hasApplied, appliedVal = true, b
			} else {
				hasApplied, appliedVal = false, false
				if err := r.skipValue(); err != nil {
					return err
				}
			}
		case "reason":
			if s, ok, err := r.readString(); err != nil {
				return err
			} else if ok {
				reason = s
			} else {
				reason = ""
				if err := r.skipValue(); err != nil {
					return err
				}
			}
		default:
			if err := r.skipValue(); err != nil {
				return err
			}
		}
	}
	if hasApplied && !appliedVal && reason == "already-finalized" {
		t.applied, t.err = false, nil
	} else {
		t.applied, t.err = false, fmt.Errorf("invalid terminal outcome response data")
	}
	return nil
}
