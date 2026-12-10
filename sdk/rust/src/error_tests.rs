use crate::{Error, ProcessError};

#[test]
fn not_found_detection_is_case_insensitive_and_specific() {
    assert!(Error::Command("Job NOT FOUND".into()).is_not_found());
    assert!(!Error::Command("database unavailable".into()).is_not_found());
    assert!(!Error::Connection("not found".into()).is_not_found());
}

#[test]
fn process_errors_keep_the_message_first_and_honor_the_limit() {
    let error = ProcessError::unrecoverable("poison payload");
    let stack = error.stack(1);

    assert!(error.is_unrecoverable());
    assert_eq!(error.message(), "poison payload");
    assert_eq!(stack, vec!["ProcessError: poison payload"]);
}

#[test]
fn error_duplicate_preserves_every_variant_and_message() {
    for err in [
        Error::Connection("conn".into()),
        Error::Auth("auth".into()),
        Error::Command("cmd".into()),
        Error::Timeout("timeout".into()),
        Error::Serialization("ser".into()),
        Error::Closed,
    ] {
        let copy = err.duplicate();
        assert_eq!(copy.to_string(), err.to_string());
        assert_eq!(std::mem::discriminant(&copy), std::mem::discriminant(&err));
    }
}
