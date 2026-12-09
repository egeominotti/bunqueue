use std::collections::BTreeMap;

use rmpv::Value;

use crate::wire_depth::MAX_MSGPACK_DEPTH;
use crate::{Error, Result};

pub const PROTOCOL_VERSION: i64 = 3;
pub const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;
/// Maximum integer representable exactly as a JS IEEE-754 `Number` (`2^53 - 1`).
pub(crate) const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;
pub type Message = Vec<(Value, Value)>;
pub(crate) type Map = Message;

pub(crate) fn map(entries: impl IntoIterator<Item = (impl Into<String>, Value)>) -> Map {
    entries
        .into_iter()
        .filter(|(_, value)| !value.is_nil())
        .map(|(key, value)| (Value::from(key.into()), value))
        .collect()
}

pub(crate) fn map_with_nil(entries: impl IntoIterator<Item = (impl Into<String>, Value)>) -> Map {
    entries
        .into_iter()
        .map(|(key, value)| (Value::from(key.into()), value))
        .collect()
}

pub(crate) fn command(name: &str, entries: Map) -> Map {
    let mut out = vec![(Value::from("cmd"), Value::from(name))];
    out.extend(entries);
    out
}

pub(crate) fn get<'a>(map: &'a Map, key: &str) -> Option<&'a Value> {
    map.iter()
        .find(|(candidate, _)| candidate.as_str() == Some(key))
        .map(|(_, value)| value)
}

pub(crate) fn as_map(value: Value) -> Result<Map> {
    match value {
        Value::Map(map) => Ok(map),
        _ => Err(Error::Serialization("expected a MessagePack map".into())),
    }
}

pub(crate) fn random_hex(byte_len: usize) -> Result<String> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = vec![0_u8; byte_len];
    getrandom::fill(&mut bytes)
        .map_err(|error| Error::Command(format!("secure id generation failed: {error}")))?;
    let mut out = String::with_capacity(byte_len * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    Ok(out)
}

pub(crate) fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| items.iter().filter_map(id_string).collect())
        .unwrap_or_default()
}

pub(crate) fn id_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_i64().map(|number| number.to_string()))
        .or_else(|| value.as_u64().map(|number| number.to_string()))
        .or_else(|| {
            value
                .as_f64()
                .filter(|number| number.is_finite() && number.fract() == 0.0)
                .map(|number| format!("{number:.0}"))
        })
}

pub(crate) fn value_as_i64(value: &Value) -> Option<i64> {
    if let Some(number) = value.as_i64() {
        return Some(number);
    }
    if let Some(number) = value.as_u64() {
        return i64::try_from(number).ok();
    }
    value.as_f64().and_then(|number| {
        if number.is_finite()
            && number.fract() == 0.0
            && number >= (i64::MIN as f64)
            && number < (i64::MAX as f64)
        {
            Some(number as i64)
        } else {
            None
        }
    })
}

pub(crate) fn value_as_u64(value: &Value) -> Option<u64> {
    if let Some(number) = value.as_u64() {
        return Some(number);
    }
    if let Some(number) = value.as_i64() {
        return u64::try_from(number).ok();
    }
    value.as_f64().and_then(|number| {
        if number.is_finite()
            && number.fract() == 0.0
            && number >= 0.0
            && number <= (MAX_SAFE_INT as f64)
        {
            Some(number as u64)
        } else {
            None
        }
    })
}

/// Validates protocol-safe shapes and converts integers outside int32 to f64.
pub(crate) fn prepare_outgoing(value: Value) -> Result<Value> {
    prepare_outgoing_depth(value, 0)
}

fn prepare_outgoing_depth(value: Value, depth: usize) -> Result<Value> {
    if depth > MAX_MSGPACK_DEPTH {
        return Err(Error::Serialization(format!(
            "MessagePack nesting exceeds maximum depth of {MAX_MSGPACK_DEPTH}"
        )));
    }
    match value {
        Value::Integer(integer) => {
            if let Some(number) = integer.as_i64() {
                if !((i32::MIN as i64)..=(i32::MAX as i64)).contains(&number) {
                    return Ok(Value::F64(number as f64));
                }
            } else if let Some(number) = integer.as_u64() {
                if number > i32::MAX as u64 {
                    return Ok(Value::F64(number as f64));
                }
            }
            Ok(Value::Integer(integer))
        }
        Value::Array(items) => Ok(Value::Array(
            items
                .into_iter()
                .map(|item| prepare_outgoing_depth(item, depth + 1))
                .collect::<Result<_>>()?,
        )),
        Value::Map(entries) => {
            let mut prepared = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                if key.as_str().is_none() {
                    return Err(Error::Serialization(
                        "MessagePack map keys must be valid UTF-8 strings".into(),
                    ));
                }
                prepared.push((key, prepare_outgoing_depth(value, depth + 1)?));
            }
            Ok(Value::Map(prepared))
        }
        Value::Ext(_, _) => Err(Error::Serialization(
            "outgoing MessagePack extensions are not allowed".into(),
        )),
        other => Ok(other),
    }
}

/// Converts msgpackr's ext-0 `undefined` extension to nil recursively.
pub(crate) fn normalize(value: Value) -> Result<Value> {
    normalize_depth(value, 0)
}

fn normalize_depth(value: Value, depth: usize) -> Result<Value> {
    if depth > MAX_MSGPACK_DEPTH {
        return Err(Error::Serialization(format!(
            "MessagePack nesting exceeds maximum depth of {MAX_MSGPACK_DEPTH}"
        )));
    }
    match value {
        Value::Ext(0, _) => Ok(Value::Nil),
        Value::Array(items) => Ok(Value::Array(
            items
                .into_iter()
                .map(|item| normalize_depth(item, depth + 1))
                .collect::<Result<_>>()?,
        )),
        Value::Map(entries) => Ok(Value::Map(
            entries
                .into_iter()
                .map(|(key, value)| {
                    Ok((
                        normalize_depth(key, depth + 1)?,
                        normalize_depth(value, depth + 1)?,
                    ))
                })
                .collect::<Result<_>>()?,
        )),
        other => Ok(other),
    }
}

/// Converts JSON values used by the conformance driver into MessagePack values.
pub fn json_to_value(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Nil,
        serde_json::Value::Bool(value) => Value::Boolean(value),
        serde_json::Value::Number(number) => number
            .as_i64()
            .map(Value::from)
            .or_else(|| number.as_u64().map(Value::from))
            .or_else(|| number.as_f64().map(Value::from))
            .unwrap_or(Value::Nil),
        serde_json::Value::String(value) => Value::from(value),
        serde_json::Value::Array(items) => {
            Value::Array(items.into_iter().map(json_to_value).collect())
        }
        serde_json::Value::Object(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, value)| (Value::from(key), json_to_value(value)))
                .collect(),
        ),
    }
}

/// Converts MessagePack values to JSON, treating ext-0 as null.
pub fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Nil | Value::Ext(0, _) => serde_json::Value::Null,
        Value::Boolean(value) => serde_json::Value::Bool(*value),
        Value::Integer(value) => value
            .as_i64()
            .map(serde_json::Value::from)
            .or_else(|| value.as_u64().map(serde_json::Value::from))
            .unwrap_or(serde_json::Value::Null),
        Value::F32(value) => serde_json::json!(value),
        Value::F64(value) => serde_json::json!(value),
        Value::String(value) => value
            .as_str()
            .map(|text| serde_json::Value::String(text.to_owned()))
            .unwrap_or(serde_json::Value::Null),
        Value::Binary(value) => serde_json::Value::Array(
            value
                .iter()
                .map(|byte| serde_json::Value::from(*byte))
                .collect(),
        ),
        Value::Array(items) => serde_json::Value::Array(items.iter().map(value_to_json).collect()),
        Value::Map(entries) => {
            let mut out = BTreeMap::new();
            for (key, value) in entries {
                if let Some(key) = key.as_str() {
                    out.insert(key.to_owned(), value_to_json(value));
                }
            }
            serde_json::to_value(out).unwrap_or(serde_json::Value::Null)
        }
        Value::Ext(_, _) => serde_json::Value::Null,
    }
}
