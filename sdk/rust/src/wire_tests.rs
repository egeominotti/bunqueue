use rmpv::Value;

use crate::Error;
use crate::connection_frame::encode_frame_with_limit;
use crate::transport::build_tls_config;
use crate::wire::{
    MAX_SAFE_INT, id_string, normalize, prepare_outgoing, value_as_i64, value_as_u64,
};
use crate::wire_depth::{MAX_MSGPACK_DEPTH, validate_msgpack_depth};

#[test]
fn outgoing_maps_reject_non_string_keys() {
    let value = Value::Map(vec![(Value::from(7), Value::from("invalid"))]);

    assert!(prepare_outgoing(value).is_err());
}

#[test]
fn outgoing_values_reject_extensions_recursively() {
    let value = Value::Map(vec![(
        Value::from("nested"),
        Value::Array(vec![Value::Ext(0, vec![0])]),
    )]);

    assert!(prepare_outgoing(value).is_err());
}

#[test]
fn outgoing_int64_values_become_float64_recursively() {
    let value = Value::Array(vec![
        Value::from(42),
        Value::Map(vec![(
            Value::from("timestamp"),
            Value::from(9_999_999_999_999_i64),
        )]),
    ]);
    let prepared = prepare_outgoing(value).unwrap();
    let items = prepared.as_array().unwrap();
    let nested = items[1].as_map().unwrap();

    assert_eq!(items[0].as_i64(), Some(42));
    assert_eq!(nested[0].1.as_f64(), Some(9_999_999_999_999_f64));
}

#[test]
fn incoming_ext_zero_becomes_nil_at_any_depth() {
    let value = Value::Map(vec![(
        Value::from("items"),
        Value::Array(vec![Value::Ext(0, vec![0])]),
    )]);
    let normalized = normalize(value).expect("within depth limit");
    let items = normalized.as_map().unwrap()[0].1.as_array().unwrap();

    assert!(items[0].is_nil());
}

#[test]
fn msgpack_depth_boundaries_are_enforced_in_all_paths() {
    let mut at_limit = Value::from(1);
    for _ in 0..MAX_MSGPACK_DEPTH {
        at_limit = Value::Array(vec![at_limit]);
    }
    let over_limit = Value::Array(vec![at_limit.clone()]);

    assert!(prepare_outgoing(at_limit.clone()).is_ok());
    assert!(prepare_outgoing(over_limit.clone()).is_err());
    assert!(normalize(at_limit.clone()).is_ok());
    assert!(normalize(over_limit).is_err());

    let mut raw_at = vec![0x91_u8; MAX_MSGPACK_DEPTH];
    raw_at.push(0x01);
    let mut raw_over = vec![0x91_u8; MAX_MSGPACK_DEPTH + 1];
    raw_over.push(0x01);
    assert!(validate_msgpack_depth(&raw_at, MAX_MSGPACK_DEPTH).is_ok());
    assert!(validate_msgpack_depth(&raw_over, MAX_MSGPACK_DEPTH).is_err());

    // Forged array32 claiming huge length must be rejected before decode
    let forged = [0xdd_u8, 0x7f, 0xff, 0xff, 0xff];
    assert!(validate_msgpack_depth(&forged, MAX_MSGPACK_DEPTH).is_err());

    // Trailing bytes after a complete MessagePack object must be rejected
    let trailing = [0x80_u8, 0x00];
    assert!(validate_msgpack_depth(&trailing, MAX_MSGPACK_DEPTH).is_err());
}

#[test]
fn encode_frame_combines_header_and_body_and_enforces_streaming_limit() {
    let small = vec![(Value::from("cmd"), Value::from("Ping"))];
    let framed = encode_frame_with_limit(small, 64).expect("fits within 64 bytes");
    assert!(framed.len() > 4);
    let len = u32::from_be_bytes([framed[0], framed[1], framed[2], framed[3]]) as usize;
    assert_eq!(len + 4, framed.len());

    let oversized = vec![
        (Value::from("cmd"), Value::from("PUSH")),
        (Value::from("data"), Value::from("x".repeat(128))),
    ];
    let err = encode_frame_with_limit(oversized, 64);
    assert!(matches!(err, Err(Error::Serialization(_))));
}

#[test]
fn build_tls_config_uses_explicit_provider_without_global_default() {
    assert!(build_tls_config(None).is_ok());
}

#[test]
fn value_as_i64_and_id_string_handle_float64_safely() {
    assert_eq!(value_as_i64(&Value::from(42_i64)), Some(42));
    assert_eq!(value_as_i64(&Value::from(99_u64)), Some(99));
    assert_eq!(value_as_i64(&Value::F64(1234.0)), Some(1234));
    assert_eq!(value_as_i64(&Value::F64(-5.0)), Some(-5));
    assert_eq!(value_as_i64(&Value::F64(1.5)), None);
    assert_eq!(value_as_i64(&Value::F64(f64::NAN)), None);
    assert_eq!(value_as_i64(&Value::F64(f64::INFINITY)), None);
    assert_eq!(value_as_i64(&Value::F64(i64::MAX as f64)), None);

    assert_eq!(id_string(&Value::F64(77.0)).as_deref(), Some("77"));
    assert_eq!(id_string(&Value::F64(1.25)), None);
    assert_eq!(id_string(&Value::F64(f64::NAN)), None);

    assert_eq!(value_as_u64(&Value::from(42_u64)), Some(42));
    assert_eq!(value_as_u64(&Value::from(99_i64)), Some(99));
    assert_eq!(value_as_u64(&Value::from(-1_i64)), None);
    assert_eq!(value_as_u64(&Value::F64(1234.0)), Some(1234));
    assert_eq!(
        value_as_u64(&Value::F64(MAX_SAFE_INT as f64)),
        Some(MAX_SAFE_INT)
    );
    assert_eq!(value_as_u64(&Value::F64((MAX_SAFE_INT + 1) as f64)), None);
    assert_eq!(value_as_u64(&Value::F64(-5.0)), None);
    assert_eq!(value_as_u64(&Value::F64(1.5)), None);
    assert_eq!(value_as_u64(&Value::F64(f64::NAN)), None);
    assert_eq!(value_as_u64(&Value::F64(f64::INFINITY)), None);
}
