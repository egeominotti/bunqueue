use rmpv::Value;

use crate::wire::{normalize, prepare_outgoing};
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
}
