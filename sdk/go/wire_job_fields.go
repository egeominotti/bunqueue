package bunqueue

func (w *wireJob) clear(bit uint64) { w.present &^= bit; w.nonNull &^= bit }

func (w *wireJob) markKey(bit uint64, k []byte) {
	w.mark(bit)
	if w.extra != nil {
		delete(w.extra, string(k))
	}
}

func (w *wireJob) markNullKey(bit uint64, k []byte) {
	w.markNull(bit)
	if w.extra != nil {
		delete(w.extra, string(k))
	}
}

func (w *wireJob) fallbackExtra(r *mpReader, k []byte, bit uint64) error {
	v, err := r.readAny()
	if err != nil {
		return err
	}
	w.clear(bit)
	w.setExtra(string(k), v)
	return nil
}

func (w *wireJob) readStrField(r *mpReader, k []byte, bit uint64, dst *string) error {
	return w.readInternStr(r, k, bit, "", dst)
}

func (w *wireJob) readInternStr(r *mpReader, k []byte, bit uint64, intern string, dst *string) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = ""
		w.markNullKey(bit, k)
		return err
	}
	if b, ok, err := r.readStrBytes(); err != nil {
		return err
	} else if ok {
		if intern != "" && string(b) == intern {
			*dst = intern
		} else {
			*dst = string(b)
		}
		w.markKey(bit, k)
		return nil
	}
	*dst = ""
	return w.fallbackExtra(r, k, bit)
}

func (w *wireJob) readStateField(r *mpReader, k []byte) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		w.state = ""
		w.markNullKey(wjState, k)
		return err
	}
	if b, ok, err := r.readStrBytes(); err != nil {
		return err
	} else if ok {
		w.state = internJobState(b)
		w.markKey(wjState, k)
		return nil
	}
	w.state = ""
	return w.fallbackExtra(r, k, wjState)
}

func (w *wireJob) readInt64Field(r *mpReader, k []byte, bit uint64, dst *int64) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = 0
		w.markNullKey(bit, k)
		return err
	}
	if n, ok, err := r.readInt64(); err != nil {
		return err
	} else if ok {
		*dst = n
		w.markKey(bit, k)
		return nil
	}
	*dst = 0
	return w.fallbackExtra(r, k, bit)
}

func (w *wireJob) readIntField(r *mpReader, k []byte, bit uint64, dst *int) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = 0
		w.markNullKey(bit, k)
		return err
	}
	if n, ok, err := r.readInt64(); err != nil {
		return err
	} else if ok {
		*dst = int(n)
		w.markKey(bit, k)
		return nil
	}
	v, err := r.readAny()
	if err != nil {
		return err
	}
	*dst = asInt(v)
	w.clear(bit)
	w.setExtra(string(k), v)
	return nil
}

func (w *wireJob) readFloatField(r *mpReader, k []byte, bit uint64, dst *float64) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = 0
		w.markNullKey(bit, k)
		return err
	}
	if f, ok, err := r.readFloat64(); err != nil {
		return err
	} else if ok {
		*dst = f
		w.markKey(bit, k)
		return nil
	}
	*dst = 0
	return w.fallbackExtra(r, k, bit)
}

func (w *wireJob) readBoolField(r *mpReader, k []byte, bit uint64, dst *bool) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = false
		w.markNullKey(bit, k)
		return err
	}
	if b, ok, err := r.readBool(); err != nil {
		return err
	} else if ok {
		*dst = b
		w.markKey(bit, k)
		return nil
	}
	*dst = false
	return w.fallbackExtra(r, k, bit)
}

func (w *wireJob) readAnyField(r *mpReader, bit uint64, dst *any) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = nil
		w.markNull(bit)
		return err
	}
	v, err := r.readAny()
	if err != nil {
		return err
	}
	*dst = v
	if v == nil {
		w.markNull(bit)
	} else {
		w.mark(bit)
	}
	return nil
}

func (w *wireJob) readKeepJobsField(r *mpReader, bit uint64, dstBool *bool, dstAny *any) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dstBool, *dstAny = false, nil
		w.markNull(bit)
		return err
	}
	if b, ok, err := r.readBool(); err != nil {
		return err
	} else if ok {
		*dstBool, *dstAny = b, nil
		w.mark(bit)
		return nil
	}
	v, err := r.readAny()
	if err != nil {
		return err
	}
	*dstBool, *dstAny = false, v
	if v == nil {
		w.markNull(bit)
	} else {
		w.mark(bit)
	}
	return nil
}

func (w *wireJob) readWeightField(r *mpReader, k []byte) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		w.weight = 0
		w.markNullKey(wjWeight, k)
		return err
	}
	startPos := r.pos
	if n, ok, err := r.readInt64(); err != nil {
		return err
	} else if ok && n >= 1 && n <= maxSafeInt {
		w.weight = n
		w.markKey(wjWeight, k)
		return nil
	}
	r.pos = startPos
	v, err := r.readAny()
	if err != nil {
		return err
	}
	w.weight = parseJobWeight(v)
	w.clear(wjWeight)
	w.setExtra("weight", v)
	return nil
}

func (w *wireJob) readIDSliceField(r *mpReader, k []byte, bit uint64, dst *[]string) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		*dst = nil
		w.markNullKey(bit, k)
		return err
	}
	n, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		*dst = nil
		return w.fallbackExtra(r, k, bit)
	}
	w.markKey(bit, k)
	if n == 0 {
		*dst = nil
		return nil
	}
	out := make([]string, n)
	for i := range n {
		s, err := r.readIDString()
		if err != nil {
			return err
		}
		out[i] = s
	}
	*dst = out
	return nil
}

func (w *wireJob) readTagsField(r *mpReader, k []byte) error {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		w.tags = nil
		w.markNullKey(wjTags, k)
		return err
	}
	n, ok, err := r.readArrayHeader()
	if err != nil {
		return err
	}
	if !ok {
		w.tags = nil
		return w.fallbackExtra(r, k, wjTags)
	}
	if n == 0 {
		w.tags = nil
		w.markKey(wjTags, k)
		return nil
	}
	tags := make([]string, 0, n)
	var rawAll []any
	for range n {
		if s, ok, err := r.readString(); err != nil {
			return err
		} else if ok {
			tags = append(tags, s)
			if rawAll != nil {
				rawAll = append(rawAll, s)
			}
			continue
		}
		v, err := r.readAny()
		if err != nil {
			return err
		}
		if rawAll == nil {
			rawAll = make([]any, 0, n)
			for _, prev := range tags {
				rawAll = append(rawAll, prev)
			}
		}
		rawAll = append(rawAll, v)
	}
	w.tags = tags
	if rawAll != nil {
		w.clear(wjTags)
		w.setExtra("tags", rawAll)
	} else {
		w.markKey(wjTags, k)
	}
	return nil
}
