package bunqueue

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/vmihailenco/msgpack/v5"
)

// skipValue advances past one complete MessagePack value without heap
// allocations up to nesting depth 16.
func (r *mpReader) skipValue() error {
	var stackBuf [16]int
	stack := stackBuf[:1]
	stack[0] = 1
	for len(stack) > 0 {
		if r.pos >= len(r.buf) {
			return errTruncatedMsgpack
		}
		stack[len(stack)-1]--
		tag := r.buf[r.pos]
		r.pos++

		children, skipBytes, err := r.stepSkipTag(tag)
		if err != nil {
			return err
		}
		if skipBytes > 0 {
			if len(r.buf)-r.pos < skipBytes {
				return errTruncatedMsgpack
			}
			r.pos += skipBytes
		}
		if children > 0 {
			if len(stack) > maxMsgpackDepth {
				return fmt.Errorf("msgpack nesting depth exceeds limit (%d)", maxMsgpackDepth)
			}
			stack = append(stack, children)
			continue
		}
		for len(stack) > 0 && stack[len(stack)-1] == 0 {
			stack = stack[:len(stack)-1]
		}
	}
	return nil
}

func (r *mpReader) stepSkipTag(tag byte) (children int, skipBytes int, err error) {
	switch {
	case tag <= 0x7f || tag >= 0xe0 || tag == 0xc0 || tag == 0xc2 || tag == 0xc3:
	case tag == 0xc1:
		return 0, 0, fmt.Errorf("invalid msgpack format byte 0xc1")
	case tag >= 0x80 && tag <= 0x8f:
		return int(tag&0x0f) * 2, 0, nil
	case tag >= 0x90 && tag <= 0x9f:
		return int(tag & 0x0f), 0, nil
	case tag >= 0xa0 && tag <= 0xbf:
		return 0, int(tag & 0x1f), nil
	case tag == 0xc4 || tag == 0xd9 || tag == 0xc7:
		if r.pos >= len(r.buf) {
			return 0, 0, errTruncatedMsgpack
		}
		n := int(r.buf[r.pos])
		r.pos++
		if tag == 0xc7 {
			n++
		}
		return 0, n, nil
	case tag == 0xc5 || tag == 0xda || tag == 0xc8:
		n, err := r.readUint16()
		extra := 0
		if tag == 0xc8 {
			extra = 1
		}
		return 0, int(n) + extra, err
	case tag == 0xc6 || tag == 0xdb || tag == 0xc9:
		n, err := r.readUint32()
		extra := 0
		if tag == 0xc9 {
			extra = 1
		}
		return 0, int(n) + extra, err
	case tag == 0xcc || tag == 0xd0:
		return 0, 1, nil
	case tag == 0xcd || tag == 0xd1 || tag == 0xd4:
		return 0, 2, nil
	case tag == 0xd5:
		return 0, 3, nil
	case tag == 0xca || tag == 0xce || tag == 0xd2:
		return 0, 4, nil
	case tag == 0xd6:
		return 0, 5, nil
	case tag == 0xcb || tag == 0xcf || tag == 0xd3:
		return 0, 8, nil
	case tag == 0xd7:
		return 0, 9, nil
	case tag == 0xd8:
		return 0, 17, nil
	case tag == 0xdc:
		n, err := r.readUint16()
		return int(n), 0, err
	case tag == 0xdd:
		n, err := r.readUint32()
		return int(n), 0, err
	case tag == 0xde:
		n, err := r.readUint16()
		return int(n) * 2, 0, err
	case tag == 0xdf:
		n, err := r.readUint32()
		return int(n) * 2, 0, err
	}
	return 0, 0, nil
}

// readAny decodes one MessagePack value into standard Go types matching
// msgpack/v5 + normalizeIncoming (copying all []byte/string values out,
// mapping ext-0 to nil, and delegating non-zero ext spans to msgpack.Unmarshal).
func (r *mpReader) readAny() (any, error) { return r.readAnyDepth(0) }

func (r *mpReader) readAnyDepth(depth int) (any, error) {
	if r.pos >= len(r.buf) {
		return nil, errTruncatedMsgpack
	}
	tag := r.buf[r.pos]
	switch {
	case tag <= 0x7f || tag >= 0xe0:
		r.pos++
		return int8(tag), nil
	case tag == 0xc0:
		r.pos++
		return nil, nil
	case tag == 0xc1:
		return nil, fmt.Errorf("invalid msgpack format byte 0xc1")
	case tag == 0xc2:
		r.pos++
		return false, nil
	case tag == 0xc3:
		r.pos++
		return true, nil
	case tag == 0xcc || tag == 0xd0:
		if len(r.buf)-r.pos < 2 {
			return nil, errTruncatedMsgpack
		}
		b := r.buf[r.pos+1]
		r.pos += 2
		if tag == 0xd0 {
			return int8(b), nil
		}
		return b, nil
	case tag == 0xcd || tag == 0xd1:
		r.pos++
		u, err := r.readUint16()
		if tag == 0xd1 {
			return int16(u), err
		}
		return u, err
	case tag == 0xce || tag == 0xd2 || tag == 0xca:
		r.pos++
		u, err := r.readUint32()
		if tag == 0xd2 {
			return int32(u), err
		}
		if tag == 0xca {
			return math.Float32frombits(u), err
		}
		return u, err
	case tag == 0xcf || tag == 0xd3 || tag == 0xcb:
		r.pos++
		u, err := r.readUint64()
		if tag == 0xd3 {
			return int64(u), err
		}
		if tag == 0xcb {
			return math.Float64frombits(u), err
		}
		return u, err
	case (tag >= 0xa0 && tag <= 0xbf) || tag == 0xd9 || tag == 0xda || tag == 0xdb:
		s, _, err := r.readString()
		return s, err
	case tag == 0xc4 || tag == 0xc5 || tag == 0xc6:
		return r.readBinaryCopy()
	case (tag >= 0x90 && tag <= 0x9f) || tag == 0xdc || tag == 0xdd:
		return r.readAnyArray(depth)
	case (tag >= 0x80 && tag <= 0x8f) || tag == 0xde || tag == 0xdf:
		return r.readAnyMap(depth)
	default:
		extType, end, isExt, err := r.extSpan()
		if err != nil {
			return nil, err
		}
		if !isExt {
			return nil, fmt.Errorf("unexpected msgpack tag 0x%02x", tag)
		}
		start := r.pos
		r.pos = end
		if extType == 0 {
			return nil, nil
		}
		var out any
		if err := msgpack.Unmarshal(r.buf[start:end], &out); err != nil {
			return nil, err
		}
		return normalizeIncoming(out), nil
	}
}

func (r *mpReader) readAnyArray(depth int) ([]any, error) {
	if depth+1 > maxMsgpackDepth {
		return nil, fmt.Errorf("msgpack nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	n, _, err := r.readArrayHeader()
	if err != nil {
		return nil, err
	}
	out := make([]any, n)
	for i := range n {
		v, err := r.readAnyDepth(depth + 1)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (r *mpReader) readAnyMap(depth int) (map[string]any, error) {
	if depth+1 > maxMsgpackDepth {
		return nil, fmt.Errorf("msgpack nesting depth exceeds limit (%d)", maxMsgpackDepth)
	}
	n, _, err := r.readMapHeader()
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, n)
	for range n {
		k, err := r.readKeyBytes()
		if err != nil {
			return nil, err
		}
		v, err := r.readAnyDepth(depth + 1)
		if err != nil {
			return nil, err
		}
		out[string(k)] = v
	}
	return out, nil
}

func (r *mpReader) readBinaryCopy() ([]byte, error) {
	tag := r.buf[r.pos]
	var hdr, n int
	switch tag {
	case 0xc4:
		if len(r.buf)-r.pos < 2 {
			return nil, errTruncatedMsgpack
		}
		hdr, n = 2, int(r.buf[r.pos+1])
	case 0xc5:
		if len(r.buf)-r.pos < 3 {
			return nil, errTruncatedMsgpack
		}
		hdr, n = 3, int(binary.BigEndian.Uint16(r.buf[r.pos+1:r.pos+3]))
	case 0xc6:
		if len(r.buf)-r.pos < 5 {
			return nil, errTruncatedMsgpack
		}
		hdr, n = 5, int(binary.BigEndian.Uint32(r.buf[r.pos+1:r.pos+5]))
	}
	if len(r.buf)-r.pos < hdr+n {
		return nil, errTruncatedMsgpack
	}
	start := r.pos + hdr
	r.pos = start + n
	out := make([]byte, n)
	copy(out, r.buf[start:r.pos])
	return out, nil
}
