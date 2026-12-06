use crate::{Error, Result};

/// Maximum nesting depth allowed for outgoing and incoming MessagePack frames.
pub(crate) const MAX_MSGPACK_DEPTH: usize = 128;

/// Iterative MessagePack structural validator run before `rmpv::decode::read_value`
/// so untrusted payloads cannot stack-overflow or pre-allocate absurd containers.
pub(crate) fn validate_msgpack_depth(bytes: &[u8], max_depth: usize) -> Result<()> {
    let mut stack: Vec<u64> = vec![1];
    let mut pos = 0_usize;
    while let Some(remaining) = stack.last_mut() {
        if *remaining == 0 {
            stack.pop();
            continue;
        }
        *remaining -= 1;
        let marker = read_u8(bytes, &mut pos)?;
        match marker {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            0xc1 => {
                return Err(Error::Serialization(
                    "invalid MessagePack marker 0xc1".into(),
                ));
            }
            0x80..=0x8f => push_container(
                &mut stack,
                u64::from(marker & 0x0f) * 2,
                bytes,
                pos,
                max_depth,
            )?,
            0x90..=0x9f => {
                push_container(&mut stack, u64::from(marker & 0x0f), bytes, pos, max_depth)?
            }
            0xa0..=0xbf => skip_bytes(bytes, &mut pos, usize::from(marker & 0x1f))?,
            0xc4 | 0xd9 => {
                let len = usize::from(read_u8(bytes, &mut pos)?);
                skip_bytes(bytes, &mut pos, len)?;
            }
            0xc5 | 0xda => {
                let len = usize::from(read_u16(bytes, &mut pos)?);
                skip_bytes(bytes, &mut pos, len)?;
            }
            0xc6 | 0xdb => {
                let len = read_u32_usize(bytes, &mut pos)?;
                skip_bytes(bytes, &mut pos, len)?;
            }
            0xc7 => {
                let len = usize::from(read_u8(bytes, &mut pos)?);
                skip_bytes(bytes, &mut pos, len.saturating_add(1))?;
            }
            0xc8 => {
                let len = usize::from(read_u16(bytes, &mut pos)?);
                skip_bytes(bytes, &mut pos, len.saturating_add(1))?;
            }
            0xc9 => {
                let len = read_u32_usize(bytes, &mut pos)?;
                let total = len.checked_add(1).ok_or_else(|| {
                    Error::Serialization("MessagePack ext length overflow".into())
                })?;
                skip_bytes(bytes, &mut pos, total)?;
            }
            0xca | 0xce | 0xd2 => skip_bytes(bytes, &mut pos, 4)?,
            0xcb | 0xcf | 0xd3 => skip_bytes(bytes, &mut pos, 8)?,
            0xcc | 0xd0 => skip_bytes(bytes, &mut pos, 1)?,
            0xcd | 0xd1 | 0xd4 => skip_bytes(bytes, &mut pos, 2)?,
            0xd5 => skip_bytes(bytes, &mut pos, 3)?,
            0xd6 => skip_bytes(bytes, &mut pos, 5)?,
            0xd7 => skip_bytes(bytes, &mut pos, 9)?,
            0xd8 => skip_bytes(bytes, &mut pos, 17)?,
            0xdc => {
                let count = u64::from(read_u16(bytes, &mut pos)?);
                push_container(&mut stack, count, bytes, pos, max_depth)?;
            }
            0xdd => {
                let count = u64::from(read_u32(bytes, &mut pos)?);
                push_container(&mut stack, count, bytes, pos, max_depth)?;
            }
            0xde => {
                let count = u64::from(read_u16(bytes, &mut pos)?) * 2;
                push_container(&mut stack, count, bytes, pos, max_depth)?;
            }
            0xdf => {
                let count = u64::from(read_u32(bytes, &mut pos)?) * 2;
                push_container(&mut stack, count, bytes, pos, max_depth)?;
            }
        }
    }
    if pos != bytes.len() {
        return Err(Error::Serialization(
            "unexpected trailing bytes in MessagePack frame".into(),
        ));
    }
    Ok(())
}

fn push_container(
    stack: &mut Vec<u64>,
    count: u64,
    bytes: &[u8],
    pos: usize,
    max_depth: usize,
) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    if stack.len() > max_depth {
        return Err(Error::Serialization(format!(
            "MessagePack nesting exceeds maximum depth of {max_depth}"
        )));
    }
    if count > (bytes.len() - pos) as u64 {
        return Err(Error::Serialization(
            "MessagePack container length exceeds remaining frame bytes".into(),
        ));
    }
    stack.push(count);
    Ok(())
}

fn read_u8(bytes: &[u8], pos: &mut usize) -> Result<u8> {
    let byte = *bytes
        .get(*pos)
        .ok_or_else(|| Error::Serialization("truncated MessagePack frame".into()))?;
    *pos += 1;
    Ok(byte)
}

fn read_u16(bytes: &[u8], pos: &mut usize) -> Result<u16> {
    let end = pos
        .checked_add(2)
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| Error::Serialization("truncated MessagePack frame".into()))?;
    let value = u16::from_be_bytes([bytes[*pos], bytes[*pos + 1]]);
    *pos = end;
    Ok(value)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32> {
    let end = pos
        .checked_add(4)
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| Error::Serialization("truncated MessagePack frame".into()))?;
    let value = u32::from_be_bytes([
        bytes[*pos],
        bytes[*pos + 1],
        bytes[*pos + 2],
        bytes[*pos + 3],
    ]);
    *pos = end;
    Ok(value)
}

fn read_u32_usize(bytes: &[u8], pos: &mut usize) -> Result<usize> {
    let value = read_u32(bytes, pos)?;
    usize::try_from(value)
        .map_err(|_| Error::Serialization("MessagePack length overflows usize".into()))
}

fn skip_bytes(bytes: &[u8], pos: &mut usize, count: usize) -> Result<()> {
    let end = pos
        .checked_add(count)
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| Error::Serialization("truncated MessagePack frame".into()))?;
    *pos = end;
    Ok(())
}
