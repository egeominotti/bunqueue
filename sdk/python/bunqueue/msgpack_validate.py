"""Iterative O(N) MessagePack frame pre-validator.

Rejects malformed frames, unused opcodes, truncated containers, trailing bytes,
excessive nesting depth, and container/element heap amplification bombs BEFORE
``msgpack.unpackb`` allocates Python objects.
"""

from __future__ import annotations

import struct
from typing import List, Tuple

MAX_MSGPACK_DEPTH = 128
MAX_MSGPACK_ELEMENTS = 500_000
MAX_MSGPACK_CONTAINERS = 65_536

# Fixed scalar/fixext payload lengths (excluding the 1-byte format tag).
_FIXED_SKIP = {
    0xCA: 4, 0xCB: 8, 0xCC: 1, 0xCD: 2, 0xCE: 4, 0xCF: 8,
    0xD0: 1, 0xD1: 2, 0xD2: 4, 0xD3: 8,
    0xD4: 2, 0xD5: 3, 0xD6: 5, 0xD7: 9, 0xD8: 17,
}
_UNPACK_H = struct.Struct(">H").unpack_from
_UNPACK_I = struct.Struct(">I").unpack_from


def _build_fixed_table() -> Tuple[int, ...]:
    table = [-1] * 256
    for op in range(0x00, 0x80):
        table[op] = 0
    for op in range(0xE0, 0x100):
        table[op] = 0
    for op in (0xC0, 0xC2, 0xC3):
        table[op] = 0
    for op, size in _FIXED_SKIP.items():
        table[op] = size
    return tuple(table)


_FIXED_TABLE = _build_fixed_table()


def validate_msgpack_frame(
    data: bytes,
    *,
    require_map: bool = True,
    max_depth: int = MAX_MSGPACK_DEPTH,
    max_elements: int = MAX_MSGPACK_ELEMENTS,
    max_containers: int = MAX_MSGPACK_CONTAINERS,
    validate_utf8: bool = True,
) -> None:
    """Validate one MessagePack frame without allocating decoded objects."""
    buf = data if isinstance(data, (bytes, bytearray)) else bytes(data)
    n = len(buf)
    if n == 0:
        raise ValueError("empty msgpack frame")
    first = buf[0]
    if require_map and not ((0x80 <= first <= 0x8F) or first == 0xDE or first == 0xDF):
        raise ValueError("top-level msgpack value must be a map")

    stack: List[int] = [1]
    stack_pop = stack.pop
    stack_append = stack.append
    fixed_table = _FIXED_TABLE
    unpack_h = _UNPACK_H
    unpack_i = _UNPACK_I
    pending = 1
    containers = 0
    elements = 0
    pos = 0

    while stack:
        if pos >= n:
            raise ValueError("truncated msgpack frame")
        rem = stack[-1] - 1
        stack[-1] = rem
        pending -= 1

        tag = buf[pos]
        pos += 1

        skip = fixed_table[tag]
        if skip >= 0:
            if skip:
                end = pos + skip
                if end > n:
                    raise ValueError("truncated msgpack scalar")
                pos = end
            if rem == 0:
                while stack and stack[-1] == 0:
                    stack_pop()
            continue

        if 0xA0 <= tag <= 0xBF:
            size = tag & 0x1F
            if size:
                end = pos + size
                if end > n:
                    raise ValueError("truncated msgpack fixstr")
                if validate_utf8:
                    buf[pos:end].decode("utf-8")
                pos = end
            if rem == 0:
                while stack and stack[-1] == 0:
                    stack_pop()
            continue

        if 0x80 <= tag <= 0x9F:
            child = ((tag & 0x0F) << 1) if tag <= 0x8F else (tag & 0x0F)
        elif tag in (0xD9, 0xDA, 0xDB):
            if tag == 0xD9:
                if pos + 1 > n:
                    raise ValueError("truncated msgpack 8-bit length")
                size, pos = buf[pos], pos + 1
            elif tag == 0xDA:
                if pos + 2 > n:
                    raise ValueError("truncated msgpack 16-bit length")
                (size,), pos = unpack_h(buf, pos), pos + 2
            else:
                if pos + 4 > n:
                    raise ValueError("truncated msgpack 32-bit length")
                (size,), pos = unpack_i(buf, pos), pos + 4
            end = pos + size
            if end > n:
                raise ValueError("truncated msgpack payload")
            if size and validate_utf8:
                buf[pos:end].decode("utf-8")
            pos = end
            if rem == 0:
                while stack and stack[-1] == 0:
                    stack_pop()
            continue
        elif tag in (0xC4, 0xC5, 0xC6, 0xC7, 0xC8, 0xC9):
            if tag in (0xC4, 0xC7):
                if pos + 1 > n:
                    raise ValueError("truncated msgpack 8-bit length")
                size, pos = buf[pos] + (1 if tag == 0xC7 else 0), pos + 1
            elif tag in (0xC5, 0xC8):
                if pos + 2 > n:
                    raise ValueError("truncated msgpack 16-bit length")
                (raw_sz,), pos = unpack_h(buf, pos), pos + 2
                size = raw_sz + (1 if tag == 0xC8 else 0)
            else:
                if pos + 4 > n:
                    raise ValueError("truncated msgpack 32-bit length")
                (raw_sz,), pos = unpack_i(buf, pos), pos + 4
                size = raw_sz + (1 if tag == 0xC9 else 0)
            end = pos + size
            if end > n:
                raise ValueError("truncated msgpack payload")
            pos = end
            if rem == 0:
                while stack and stack[-1] == 0:
                    stack_pop()
            continue
        elif tag == 0xC1:
            raise ValueError("invalid msgpack opcode 0xc1")
        elif tag == 0xDC:
            if pos + 2 > n:
                raise ValueError("truncated msgpack array16")
            (child,), pos = unpack_h(buf, pos), pos + 2
        elif tag == 0xDD:
            if pos + 4 > n:
                raise ValueError("truncated msgpack array32")
            (child,), pos = unpack_i(buf, pos), pos + 4
        elif tag == 0xDE:
            if pos + 2 > n:
                raise ValueError("truncated msgpack map16")
            (pairs,), pos = unpack_h(buf, pos), pos + 2
            child = pairs << 1
        elif tag == 0xDF:
            if pos + 4 > n:
                raise ValueError("truncated msgpack map32")
            (pairs,), pos = unpack_i(buf, pos), pos + 4
            child = pairs << 1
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
            stack_append(child)
        elif rem == 0:
            while stack and stack[-1] == 0:
                stack_pop()

    if pos != n:
        raise ValueError("trailing bytes in msgpack frame")
