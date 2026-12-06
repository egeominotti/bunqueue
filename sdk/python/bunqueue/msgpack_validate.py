"""Iterative O(N) MessagePack frame pre-validator.

Rejects malformed frames, unused opcodes, truncated containers, trailing bytes,
excessive nesting depth, and container/element heap amplification bombs BEFORE
``msgpack.unpackb`` allocates Python objects.
"""

from __future__ import annotations

import struct
from typing import List

MAX_MSGPACK_DEPTH = 128
MAX_MSGPACK_ELEMENTS = 500_000
MAX_MSGPACK_CONTAINERS = 65_536

# Fixed scalar/fixext payload lengths (excluding the 1-byte format tag).
_FIXED_SKIP = {
    0xCA: 4,
    0xCB: 8,
    0xCC: 1,
    0xCD: 2,
    0xCE: 4,
    0xCF: 8,
    0xD0: 1,
    0xD1: 2,
    0xD2: 4,
    0xD3: 8,
    0xD4: 2,
    0xD5: 3,
    0xD6: 5,
    0xD7: 9,
    0xD8: 17,
}


def validate_msgpack_frame(
    data: bytes,
    *,
    require_map: bool = True,
    max_depth: int = MAX_MSGPACK_DEPTH,
    max_elements: int = MAX_MSGPACK_ELEMENTS,
    max_containers: int = MAX_MSGPACK_CONTAINERS,
) -> None:
    """Validate one MessagePack frame without allocating decoded objects."""
    n = len(data)
    if n == 0:
        raise ValueError("empty msgpack frame")
    first = data[0]
    if require_map and not ((0x80 <= first <= 0x8F) or first in (0xDE, 0xDF)):
        raise ValueError("top-level msgpack value must be a map")

    stack: List[int] = [1]
    pending = 1
    containers = 0
    elements = 0
    pos = 0

    while stack:
        if pos >= n:
            raise ValueError("truncated msgpack frame")
        stack[-1] -= 1
        pending -= 1

        tag = data[pos]
        pos += 1

        # Positive/negative fixint, nil, false, true
        if tag <= 0x7F or tag >= 0xE0 or tag in (0xC0, 0xC2, 0xC3):
            while stack and stack[-1] == 0:
                stack.pop()
            continue
        if tag == 0xC1:
            raise ValueError("invalid msgpack opcode 0xc1")

        # fixstr
        if 0xA0 <= tag <= 0xBF:
            skip = tag & 0x1F
            if pos + skip > n:
                raise ValueError("truncated msgpack fixstr")
            pos += skip
            while stack and stack[-1] == 0:
                stack.pop()
            continue

        # Fixed-width numbers and fixext
        fixed = _FIXED_SKIP.get(tag)
        if fixed is not None:
            if pos + fixed > n:
                raise ValueError("truncated msgpack scalar")
            pos += fixed
            while stack and stack[-1] == 0:
                stack.pop()
            continue

        # Variable-length bin / str / ext
        if tag in (0xC4, 0xD9, 0xC7):
            if pos + 1 > n:
                raise ValueError("truncated msgpack 8-bit length")
            size = data[pos]
            pos += 1
            extra = 1 if tag == 0xC7 else 0
            if pos + size + extra > n:
                raise ValueError("truncated msgpack payload")
            pos += size + extra
            while stack and stack[-1] == 0:
                stack.pop()
            continue
        if tag in (0xC5, 0xDA, 0xC8):
            if pos + 2 > n:
                raise ValueError("truncated msgpack 16-bit length")
            (size,) = struct.unpack_from(">H", data, pos)
            pos += 2
            extra = 1 if tag == 0xC8 else 0
            if pos + size + extra > n:
                raise ValueError("truncated msgpack payload")
            pos += size + extra
            while stack and stack[-1] == 0:
                stack.pop()
            continue
        if tag in (0xC6, 0xDB, 0xC9):
            if pos + 4 > n:
                raise ValueError("truncated msgpack 32-bit length")
            (size,) = struct.unpack_from(">I", data, pos)
            pos += 4
            extra = 1 if tag == 0xC9 else 0
            if pos + size + extra > n:
                raise ValueError("truncated msgpack payload")
            pos += size + extra
            while stack and stack[-1] == 0:
                stack.pop()
            continue

        # Containers: fixmap, fixarray, array16/32, map16/32
        if 0x80 <= tag <= 0x8F:
            child = (tag & 0x0F) * 2
        elif 0x90 <= tag <= 0x9F:
            child = tag & 0x0F
        elif tag == 0xDC:
            if pos + 2 > n:
                raise ValueError("truncated msgpack array16")
            (child,) = struct.unpack_from(">H", data, pos)
            pos += 2
        elif tag == 0xDD:
            if pos + 4 > n:
                raise ValueError("truncated msgpack array32")
            (child,) = struct.unpack_from(">I", data, pos)
            pos += 4
        elif tag == 0xDE:
            if pos + 2 > n:
                raise ValueError("truncated msgpack map16")
            (pairs,) = struct.unpack_from(">H", data, pos)
            pos += 2
            child = pairs * 2
        elif tag == 0xDF:
            if pos + 4 > n:
                raise ValueError("truncated msgpack map32")
            (pairs,) = struct.unpack_from(">I", data, pos)
            pos += 4
            child = pairs * 2
        else:
            raise ValueError(f"unsupported msgpack opcode 0x{tag:02x}")

        containers += 1
        if containers > max_containers:
            raise ValueError(f"msgpack container count exceeds limit {max_containers}")
        if len(stack) > max_depth:
            raise ValueError(f"msgpack nesting depth exceeds limit {max_depth}")
        elements += child
        if elements > max_elements:
            raise ValueError(f"msgpack element count exceeds limit {max_elements}")
        pending += child
        if pending > n - pos:
            raise ValueError("truncated msgpack container")
        if child > 0:
            stack.append(child)
        else:
            while stack and stack[-1] == 0:
                stack.pop()

    if pos != n:
        raise ValueError("trailing bytes in msgpack frame")
