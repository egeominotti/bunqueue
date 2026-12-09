use crate::{Error, Result};

/// Maximum UTF-16 code-unit length of a worker name.
pub(crate) const MAX_WORKER_NAME_LENGTH: usize = 256;

pub(crate) const INVALID_WORKER_NAME_ERROR: &str =
    "name must be a non-empty string (max 256 chars)";

/// Validates an optional worker name before any network I/O occurs.
pub(crate) fn validate_worker_name(name: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = name else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains('\0')
        || trimmed.encode_utf16().count() > MAX_WORKER_NAME_LENGTH
    {
        return Err(Error::Command(INVALID_WORKER_NAME_ERROR.into()));
    }
    Ok(Some(trimmed.to_owned()))
}

/// Returns the trimmed worker name when present and non-empty.
pub(crate) fn trimmed_worker_name(name: Option<&str>) -> Option<&str> {
    name.map(str::trim).filter(|trimmed| !trimmed.is_empty())
}

#[cfg(test)]
mod tests {
    use rmpv::Value;

    use super::{
        INVALID_WORKER_NAME_ERROR, MAX_WORKER_NAME_LENGTH, trimmed_worker_name,
        validate_worker_name,
    };
    use crate::wire::get;
    use crate::worker_limits::build_pull_fields;
    use crate::{Error, WorkerOptions};

    #[test]
    fn validate_worker_name_accepts_none_and_trims_valid_names() {
        assert_eq!(validate_worker_name(None).expect("none"), None);
        assert_eq!(
            validate_worker_name(Some("billing-worker-1")).expect("plain"),
            Some("billing-worker-1".into())
        );
        assert_eq!(
            validate_worker_name(Some("  billing-worker-1\t\n ")).expect("trimmed"),
            Some("billing-worker-1".into())
        );
        let max_ascii = "a".repeat(MAX_WORKER_NAME_LENGTH);
        assert_eq!(
            validate_worker_name(Some(&max_ascii)).expect("256 ascii"),
            Some(max_ascii.clone())
        );
        let padded_max = format!("  {max_ascii}  ");
        assert_eq!(
            validate_worker_name(Some(&padded_max)).expect("padded 256 ascii"),
            Some(max_ascii)
        );
        let max_utf16 = "🚀".repeat(128);
        assert_eq!(
            validate_worker_name(Some(&max_utf16)).expect("256 utf16"),
            Some(max_utf16)
        );
        assert_eq!(trimmed_worker_name(None), None);
        assert_eq!(trimmed_worker_name(Some("   ")), None);
        assert_eq!(trimmed_worker_name(Some("  gpu-1  ")), Some("gpu-1"));
    }

    #[test]
    fn validate_worker_name_rejects_empty_whitespace_nul_and_overlong() {
        let cases = [
            String::new(),
            "   ".into(),
            "\t\r\n".into(),
            "\0".into(),
            "bad\0name".into(),
            " \0 ".into(),
            "x".repeat(MAX_WORKER_NAME_LENGTH + 1),
            "🚀".repeat(129),
        ];
        for invalid in &cases {
            let err = validate_worker_name(Some(invalid))
                .expect_err("invalid worker name must be rejected");
            assert!(
                matches!(err, Error::Command(ref msg) if msg == INVALID_WORKER_NAME_ERROR),
                "unexpected error for {invalid:?}: {err:?}"
            );
        }
    }

    #[test]
    fn build_pull_fields_emits_worker_name_only_when_set() {
        let default_fields = build_pull_fields("emails", "worker-1", &WorkerOptions::default());
        assert_eq!(
            get(&default_fields, "owner"),
            Some(&Value::from("worker-1"))
        );
        assert_eq!(get(&default_fields, "workerName"), None);

        let blank_opts = WorkerOptions {
            name: Some("   ".into()),
            ..Default::default()
        };
        let blank_fields = build_pull_fields("emails", "worker-1", &blank_opts);
        assert_eq!(get(&blank_fields, "workerName"), None);

        let named_opts = WorkerOptions {
            name: Some("  gpu-worker-1  ".into()),
            ..Default::default()
        };
        let named_fields = build_pull_fields("emails", "worker-1", &named_opts);
        assert_eq!(get(&named_fields, "owner"), Some(&Value::from("worker-1")));
        assert_eq!(
            get(&named_fields, "workerName"),
            Some(&Value::from("gpu-worker-1"))
        );
    }
}
