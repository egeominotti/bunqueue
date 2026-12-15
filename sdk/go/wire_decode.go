package bunqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
)

var errTruncatedMsgpack = errors.New("truncated msgpack frame")

// mpReader is a zero-dependency MessagePack cursor operating over a byte slice
// already structurally validated by validateMsgpackFrame. Every retained []byte
// and string is copied out so the underlying frame buffer may be reused safely.
type mpReader struct {
	buf []byte
	pos int
}

func (r *mpReader) readUint16() (uint16, error) {
	if len(r.buf)-r.pos < 2 {
		return 0, errTruncatedMsgpack
	}
	r.pos += 2
	return binary.BigEndian.Uint16(r.buf[r.pos-2 : r.pos]), nil
}

func (r *mpReader) readUint32() (uint32, error) {
	if len(r.buf)-r.pos < 4 {
		return 0, errTruncatedMsgpack
	}
	r.pos += 4
	return binary.BigEndian.Uint32(r.buf[r.pos-4 : r.pos]), nil
}

func (r *mpReader) readUint64() (uint64, error) {
	if len(r.buf)-r.pos < 8 {
		return 0, errTruncatedMsgpack
	}
	r.pos += 8
	return binary.BigEndian.Uint64(r.buf[r.pos-8 : r.pos]), nil
}

func (r *mpReader) readContainerLen(fixLow, fixHigh, tag16, tag32 byte) (int, bool, error) {
	if r.pos >= len(r.buf) {
		return 0, false, errTruncatedMsgpack
	}
	tag := r.buf[r.pos]
	if tag >= fixLow && tag <= fixHigh {
		r.pos++
		return int(tag & 0x0f), true, nil
	}
	if tag == tag16 {
		r.pos++
		n, err := r.readUint16()
		return int(n), err == nil, err
	}
	if tag == tag32 {
		r.pos++
		n, err := r.readUint32()
		return int(n), err == nil, err
	}
	return 0, false, nil
}

func (r *mpReader) readMapHeader() (int, bool, error) {
	return r.readContainerLen(0x80, 0x8f, 0xde, 0xdf)
}

func (r *mpReader) readArrayHeader() (int, bool, error) {
	return r.readContainerLen(0x90, 0x9f, 0xdc, 0xdd)
}

func (r *mpReader) readStrBytes() ([]byte, bool, error) {
	if r.pos >= len(r.buf) {
		return nil, false, errTruncatedMsgpack
	}
	tag, rem := r.buf[r.pos], len(r.buf)-r.pos
	var hdr, n int
	switch {
	case tag >= 0xa0 && tag <= 0xbf:
		hdr, n = 1, int(tag&0x1f)
	case tag == 0xd9 && rem >= 2:
		hdr, n = 2, int(r.buf[r.pos+1])
	case tag == 0xda && rem >= 3:
		hdr, n = 3, int(binary.BigEndian.Uint16(r.buf[r.pos+1:r.pos+3]))
	case tag == 0xdb && rem >= 5:
		hdr, n = 5, int(binary.BigEndian.Uint32(r.buf[r.pos+1:r.pos+5]))
	default:
		if tag == 0xd9 || tag == 0xda || tag == 0xdb {
			return nil, false, errTruncatedMsgpack
		}
		return nil, false, nil
	}
	if rem < hdr+n {
		return nil, false, errTruncatedMsgpack
	}
	start := r.pos + hdr
	r.pos = start + n
	return r.buf[start:r.pos], true, nil
}

func (r *mpReader) readKeyBytes() ([]byte, error) {
	b, ok, err := r.readStrBytes()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("expected string map key, got 0x%02x", r.buf[r.pos])
	}
	return b, nil
}

func (r *mpReader) readString() (string, bool, error) {
	b, ok, err := r.readStrBytes()
	if err != nil || !ok {
		return "", ok, err
	}
	return string(b), true, nil
}

func (r *mpReader) extSpan() (extType int8, end int, isExt bool, err error) {
	if r.pos >= len(r.buf) {
		return 0, 0, false, errTruncatedMsgpack
	}
	tag, rem := r.buf[r.pos], len(r.buf)-r.pos
	var hdr, n int
	switch {
	case tag >= 0xd4 && tag <= 0xd8:
		hdr, n = 2, 1<<(tag-0xd4)
	case tag == 0xc7 && rem >= 3:
		hdr, n = 3, int(r.buf[r.pos+1])
	case tag == 0xc8 && rem >= 4:
		hdr, n = 4, int(binary.BigEndian.Uint16(r.buf[r.pos+1:r.pos+3]))
	case tag == 0xc9 && rem >= 6:
		hdr, n = 6, int(binary.BigEndian.Uint32(r.buf[r.pos+1:r.pos+5]))
	default:
		if tag == 0xc7 || tag == 0xc8 || tag == 0xc9 {
			return 0, 0, true, errTruncatedMsgpack
		}
		return 0, 0, false, nil
	}
	if rem < hdr+n {
		return 0, 0, true, errTruncatedMsgpack
	}
	return int8(r.buf[r.pos+hdr-1]), r.pos + hdr + n, true, nil
}

func (r *mpReader) consumeNilOrExt0() (bool, error) {
	if r.pos >= len(r.buf) {
		return false, errTruncatedMsgpack
	}
	if r.buf[r.pos] == 0xc0 {
		r.pos++
		return true, nil
	}
	extType, end, isExt, err := r.extSpan()
	if err != nil || !isExt || extType != 0 {
		return false, err
	}
	r.pos = end
	return true, nil
}

func (r *mpReader) readBool() (bool, bool, error) {
	if r.pos >= len(r.buf) {
		return false, false, errTruncatedMsgpack
	}
	if r.buf[r.pos] == 0xc2 {
		r.pos++
		return false, true, nil
	}
	if r.buf[r.pos] == 0xc3 {
		r.pos++
		return true, true, nil
	}
	return false, false, nil
}

func (r *mpReader) readInt64() (int64, bool, error) {
	if r.pos >= len(r.buf) {
		return 0, false, errTruncatedMsgpack
	}
	tag, rem := r.buf[r.pos], len(r.buf)-r.pos
	switch {
	case tag <= 0x7f:
		r.pos++
		return int64(tag), true, nil
	case tag >= 0xe0:
		r.pos++
		return int64(int8(tag)), true, nil
	case (tag == 0xcc || tag == 0xd0) && rem >= 2:
		b := r.buf[r.pos+1]
		r.pos += 2
		if tag == 0xd0 {
			return int64(int8(b)), true, nil
		}
		return int64(b), true, nil
	case (tag == 0xcd || tag == 0xd1) && rem >= 3:
		u := binary.BigEndian.Uint16(r.buf[r.pos+1 : r.pos+3])
		r.pos += 3
		if tag == 0xd1 {
			return int64(int16(u)), true, nil
		}
		return int64(u), true, nil
	case (tag == 0xce || tag == 0xd2) && rem >= 5:
		u := binary.BigEndian.Uint32(r.buf[r.pos+1 : r.pos+5])
		r.pos += 5
		if tag == 0xd2 {
			return int64(int32(u)), true, nil
		}
		return int64(u), true, nil
	case (tag == 0xcf || tag == 0xd3) && rem >= 9:
		u := binary.BigEndian.Uint64(r.buf[r.pos+1 : r.pos+9])
		if tag == 0xcf && u > math.MaxInt64 {
			return 0, false, nil
		}
		r.pos += 9
		return int64(u), true, nil
	case (tag == 0xca && rem >= 5) || (tag == 0xcb && rem >= 9):
		return r.readExactFloatInt64(tag)
	}
	if (tag >= 0xcc && tag <= 0xd3) || tag == 0xca || tag == 0xcb {
		return 0, false, errTruncatedMsgpack
	}
	return 0, false, nil
}

func (r *mpReader) readExactFloatInt64(tag byte) (int64, bool, error) {
	var f float64
	width := 5
	if tag == 0xca {
		f = float64(math.Float32frombits(binary.BigEndian.Uint32(r.buf[r.pos+1 : r.pos+5])))
	} else {
		width = 9
		f = math.Float64frombits(binary.BigEndian.Uint64(r.buf[r.pos+1 : r.pos+9]))
	}
	if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) &&
		f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
		r.pos += width
		return int64(f), true, nil
	}
	return 0, false, nil
}

func (r *mpReader) readFloat64() (float64, bool, error) {
	if r.pos >= len(r.buf) {
		return 0, false, errTruncatedMsgpack
	}
	switch r.buf[r.pos] {
	case 0xca:
		r.pos++
		u, err := r.readUint32()
		return float64(math.Float32frombits(u)), err == nil, err
	case 0xcb:
		r.pos++
		u, err := r.readUint64()
		return math.Float64frombits(u), err == nil, err
	case 0xcf:
		r.pos++
		u, err := r.readUint64()
		return float64(u), err == nil, err
	default:
		n, ok, err := r.readInt64()
		return float64(n), ok, err
	}
}

func (r *mpReader) readIDString() (string, error) {
	if isNil, err := r.consumeNilOrExt0(); err != nil || isNil {
		return "", err
	}
	if s, ok, err := r.readString(); err != nil || ok {
		return s, err
	}
	if r.buf[r.pos] == 0xcf && len(r.buf)-r.pos >= 9 {
		u := binary.BigEndian.Uint64(r.buf[r.pos+1 : r.pos+9])
		r.pos += 9
		return strconv.FormatUint(u, 10), nil
	}
	if n, ok, err := r.readInt64(); err != nil || ok {
		return strconv.FormatInt(n, 10), err
	}
	if f, ok, err := r.readFloat64(); err != nil || ok {
		return floatIDString(f), err
	}
	val, err := r.readAny()
	if err != nil {
		return "", err
	}
	return toIDString(val), nil
}
