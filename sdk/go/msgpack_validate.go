package bunqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// maxMsgpackDepth caps container nesting on both incoming wire frames and
// outgoing jsSafe encoding to prevent stack overflow DoS.
const maxMsgpackDepth = 128

// validateMsgpackFrame performs an iterative O(N) structural validation of a
// single MessagePack value before msgpack.Unmarshal runs:
//   - verifies every declared container/string/binary/ext length against
//     remaining bytes (preventing OOM allocation DoS on forged 32-bit lengths),
//   - enforces maxMsgpackDepth container nesting (preventing stack overflow),
//   - rejects unused format bytes (0xc1) and trailing garbage bytes.
func validateMsgpackFrame(body []byte) error {
	if len(body) == 0 {
		return errors.New("empty msgpack frame")
	}
	// stack[0] is the virtual root slot; len(stack) when entering a container
	// equals that container's 1-based nesting depth.
	stack := make([]uint64, 1, 16)
	stack[0] = 1
	var pending uint64 = 1
	pos := 0

	for len(stack) > 0 {
		if pos >= len(body) {
			return errors.New("truncated msgpack frame")
		}
		stack[len(stack)-1]--
		pending--

		tag := body[pos]
		pos++

		var isContainer bool
		var needed uint64

		switch {
		case tag <= 0x7f || tag >= 0xe0:
			// positive / negative fixint
		case tag >= 0x80 && tag <= 0x8f:
			isContainer = true
			needed = uint64(tag&0x0f) * 2
		case tag >= 0x90 && tag <= 0x9f:
			isContainer = true
			needed = uint64(tag & 0x0f)
		case tag >= 0xa0 && tag <= 0xbf:
			if err := advanceBytes(body, &pos, uint64(tag&0x1f)); err != nil {
				return err
			}
		case tag == 0xc0 || tag == 0xc2 || tag == 0xc3:
			// nil, false, true
		case tag == 0xc1:
			return errors.New("invalid msgpack format byte 0xc1")
		case tag == 0xc4 || tag == 0xd9:
			if err := advanceLengthPrefixed(body, &pos, 1, 0); err != nil {
				return err
			}
		case tag == 0xc5 || tag == 0xda:
			if err := advanceLengthPrefixed(body, &pos, 2, 0); err != nil {
				return err
			}
		case tag == 0xc6 || tag == 0xdb:
			if err := advanceLengthPrefixed(body, &pos, 4, 0); err != nil {
				return err
			}
		case tag == 0xc7:
			if err := advanceLengthPrefixed(body, &pos, 1, 1); err != nil {
				return err
			}
		case tag == 0xc8:
			if err := advanceLengthPrefixed(body, &pos, 2, 1); err != nil {
				return err
			}
		case tag == 0xc9:
			if err := advanceLengthPrefixed(body, &pos, 4, 1); err != nil {
				return err
			}
		case tag == 0xcc || tag == 0xd0:
			if err := advanceBytes(body, &pos, 1); err != nil {
				return err
			}
		case tag == 0xcd || tag == 0xd1 || tag == 0xd4:
			if err := advanceBytes(body, &pos, 2); err != nil {
				return err
			}
		case tag == 0xd5:
			if err := advanceBytes(body, &pos, 3); err != nil {
				return err
			}
		case tag == 0xca || tag == 0xce || tag == 0xd2:
			if err := advanceBytes(body, &pos, 4); err != nil {
				return err
			}
		case tag == 0xd6:
			if err := advanceBytes(body, &pos, 5); err != nil {
				return err
			}
		case tag == 0xcb || tag == 0xcf || tag == 0xd3:
			if err := advanceBytes(body, &pos, 8); err != nil {
				return err
			}
		case tag == 0xd7:
			if err := advanceBytes(body, &pos, 9); err != nil {
				return err
			}
		case tag == 0xd8:
			if err := advanceBytes(body, &pos, 17); err != nil {
				return err
			}
		case tag == 0xdc:
			n, err := readUintBE(body, &pos, 2)
			if err != nil {
				return err
			}
			isContainer = true
			needed = n
		case tag == 0xdd:
			n, err := readUintBE(body, &pos, 4)
			if err != nil {
				return err
			}
			isContainer = true
			needed = n
		case tag == 0xde:
			n, err := readUintBE(body, &pos, 2)
			if err != nil {
				return err
			}
			isContainer = true
			needed = n * 2
		case tag == 0xdf:
			n, err := readUintBE(body, &pos, 4)
			if err != nil {
				return err
			}
			isContainer = true
			needed = n * 2
		}

		if isContainer {
			if len(stack) > maxMsgpackDepth {
				return fmt.Errorf("msgpack nesting depth exceeds limit (%d)", maxMsgpackDepth)
			}
			rem := uint64(len(body) - pos)
			if needed > rem || pending+needed > rem {
				return errors.New("msgpack container length exceeds remaining bytes")
			}
			if needed > 0 {
				stack = append(stack, needed)
				pending += needed
				continue
			}
		}

		for len(stack) > 0 && stack[len(stack)-1] == 0 {
			stack = stack[:len(stack)-1]
		}
	}

	if pos != len(body) {
		return fmt.Errorf("msgpack frame has %d trailing bytes", len(body)-pos)
	}
	return nil
}

func readUintBE(body []byte, pos *int, width int) (uint64, error) {
	if len(body)-*pos < width {
		return 0, errors.New("truncated msgpack length header")
	}
	var value uint64
	switch width {
	case 1:
		value = uint64(body[*pos])
	case 2:
		value = uint64(binary.BigEndian.Uint16(body[*pos : *pos+2]))
	case 4:
		value = uint64(binary.BigEndian.Uint32(body[*pos : *pos+4]))
	}
	*pos += width
	return value, nil
}

func advanceBytes(body []byte, pos *int, n uint64) error {
	if n > uint64(len(body)-*pos) {
		return errors.New("msgpack payload length exceeds remaining bytes")
	}
	*pos += int(n)
	return nil
}

func advanceLengthPrefixed(body []byte, pos *int, width int, extra uint64) error {
	n, err := readUintBE(body, pos, width)
	if err != nil {
		return err
	}
	return advanceBytes(body, pos, n+extra)
}
