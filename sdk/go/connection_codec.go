package bunqueue

import (
	"bytes"
	"fmt"
	"io"
	"reflect"
	"sync"

	"github.com/vmihailenco/msgpack/v5"
)

// jsUndefined is an intermediate decoder target for msgpackr ext id 0.
// normalizeIncoming replaces it recursively with nil before data is exposed.
type jsUndefined struct{}

func init() {
	msgpack.RegisterExtDecoder(0, jsUndefined{}, func(d *msgpack.Decoder, _ reflect.Value, extLen int) error {
		if extLen < 0 {
			return fmt.Errorf("invalid ext length: %d", extLen)
		}
		if extLen == 0 {
			return nil
		}
		if extLen <= 64 {
			if br, ok := d.Buffered().(io.ByteReader); ok {
				for range extLen {
					if _, err := br.ReadByte(); err != nil {
						return err
					}
				}
				return nil
			}
			var discard [64]byte
			_, err := io.ReadFull(d.Buffered(), discard[:extLen])
			return err
		}
		_, err := io.CopyN(io.Discard, d.Buffered(), int64(extLen))
		return err
	})
}

const maxPooledFrameBytes = 64 * 1024

type pooledFrameEncoder struct {
	buf bytes.Buffer
	enc *msgpack.Encoder
}

var frameEncoderPool = sync.Pool{
	New: func() any {
		pe := &pooledFrameEncoder{}
		pe.buf.Grow(512)
		pe.enc = msgpack.NewEncoder(&pe.buf)
		pe.enc.UseCompactInts(true)
		return pe
	},
}

func encodeFrameToPool(value any) (*pooledFrameEncoder, error) {
	safe, err := jsSafe(value)
	if err != nil {
		return nil, &ConnectionError{Message: "encode failed: " + err.Error()}
	}
	pe := frameEncoderPool.Get().(*pooledFrameEncoder)
	pe.buf.Reset()
	pe.enc.Reset(&pe.buf)
	pe.enc.UseCompactInts(true)
	if err := pe.enc.Encode(safe); err != nil {
		releaseFrameEncoder(pe)
		return nil, &ConnectionError{Message: "encode failed: " + err.Error()}
	}
	return pe, nil
}

func releaseFrameEncoder(pe *pooledFrameEncoder) {
	if pe == nil || pe.buf.Cap() > maxPooledFrameBytes {
		return
	}
	pe.buf.Reset()
	frameEncoderPool.Put(pe)
}

// encodeFrame uses compact ints in addition to the recursive jsSafe guard.
func encodeFrame(value any) ([]byte, error) {
	pe, err := encodeFrameToPool(value)
	if err != nil {
		return nil, err
	}
	raw := pe.buf.Bytes()
	out := make([]byte, len(raw))
	copy(out, raw)
	releaseFrameEncoder(pe)
	return out, nil
}

func normalizeIncoming(value any) any {
	out, _ := normalizeIncomingInner(value)
	return out
}

func normalizeIncomingInner(value any) (any, bool) {
	switch item := value.(type) {
	case jsUndefined:
		return nil, true
	case map[string]any:
		for key, nested := range item {
			if norm, changed := normalizeIncomingInner(nested); changed {
				item[key] = norm
			}
		}
		return value, false
	case []any:
		for index, nested := range item {
			if norm, changed := normalizeIncomingInner(nested); changed {
				item[index] = norm
			}
		}
		return value, false
	default:
		return value, false
	}
}
