use rmpv::Value;

use crate::wire::{
    MAX_SAFE_INT, Map, command, get, map_with_nil, prepare_outgoing, value_as_i64, value_as_u64,
    value_to_json,
};
use crate::{Error, Job, Result};

pub const DEFAULT_STREAM_EVENT: &str = "chunk";
pub const MAX_STREAM_EVENT_LENGTH: usize = 64;
pub const MAX_STREAM_CHUNK_BYTES: usize = 65_536;
pub const MAX_STREAM_CHUNKS_PER_JOB: u64 = 1_024;
const MAX_JOB_ID_UTF16_LEN: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct JobStreamChunk {
    pub seq: u64,
    pub event: String,
    pub data: Value,
    pub timestamp: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JobStreamReceipt {
    pub seq: u64,
    pub event: String,
    pub timestamp: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JobStreamResult {
    pub chunks: Vec<JobStreamChunk>,
    pub closed: bool,
    pub state: Option<String>,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum JobStreamEvent {
    Chunk(JobStreamChunk),
    Done {
        job_id: String,
        state: String,
        result: Option<Value>,
        error: Option<String>,
        truncated: bool,
    },
}

impl Job {
    /// Appends an incremental stream chunk with the default `"chunk"` event.
    pub fn stream(&self, data: Value) -> Result<JobStreamReceipt> {
        self.stream_chunk(None, data)
    }

    /// Appends an incremental stream chunk with a custom event name.
    pub fn stream_event(&self, event: &str, data: Value) -> Result<JobStreamReceipt> {
        self.stream_chunk(Some(event), data)
    }

    fn stream_chunk(&self, event: Option<&str>, data: Value) -> Result<JobStreamReceipt> {
        let job_id = self.id();
        validate_job_id(&job_id)?;
        let normalized_event = normalize_stream_event(event)?;
        let prepared_data = validate_stream_data(&data)?;
        let mut fields = map_with_nil([
            ("id", Value::from(job_id)),
            ("data", prepared_data),
            ("event", Value::from(normalized_event.clone())),
        ]);
        if let Some(token) = self.token() {
            fields.push((Value::from("token"), Value::from(token)));
        }
        let response = self.connection.call(command("StreamChunk", fields))?;
        parse_receipt(&response, &normalized_event)
    }
}

pub(crate) fn normalize_stream_event(event: Option<&str>) -> Result<String> {
    let Some(raw) = event else {
        return Ok(DEFAULT_STREAM_EVENT.to_owned());
    };
    if raw.chars().any(|ch| matches!(ch, '\r' | '\n' | '\0')) {
        return Err(Error::Command(
            "Stream event name cannot contain CR, LF, or NUL characters".into(),
        ));
    }
    let trimmed = raw.trim();
    let utf16_len = trimmed.encode_utf16().count();
    if trimmed.is_empty() || utf16_len > MAX_STREAM_EVENT_LENGTH {
        return Err(Error::Command(format!(
            "Stream event name must be 1 to {MAX_STREAM_EVENT_LENGTH} characters"
        )));
    }
    if trimmed == "done" {
        return Err(Error::Command(
            "Stream event name \"done\" is reserved".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn validate_stream_data(data: &Value) -> Result<Value> {
    let prepared = prepare_outgoing(data.clone())?;
    let json = value_to_json(&prepared);
    let encoded = serde_json::to_vec(&json).map_err(|error| {
        Error::Serialization(format!(
            "Stream chunk data must be JSON-serializable: {error}"
        ))
    })?;
    if encoded.len() > MAX_STREAM_CHUNK_BYTES {
        return Err(Error::Command(format!(
            "Stream chunk data ({} bytes) exceeds maximum {MAX_STREAM_CHUNK_BYTES} bytes",
            encoded.len()
        )));
    }
    Ok(prepared)
}

pub(crate) fn validate_job_id(job_id: &str) -> Result<()> {
    let utf16_len = job_id.encode_utf16().count();
    if job_id.is_empty() || utf16_len > MAX_JOB_ID_UTF16_LEN {
        return Err(Error::Command(
            "Job ID must be a non-empty string (1..=256 characters)".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_after_seq(after_seq: u64) -> Result<()> {
    if after_seq > MAX_SAFE_INT {
        return Err(Error::Command(format!(
            "after_seq must be a non-negative safe integer (0..={MAX_SAFE_INT})"
        )));
    }
    Ok(())
}

pub(crate) fn validate_limit(limit: Option<u64>) -> Result<Option<u64>> {
    let Some(value) = limit else {
        return Ok(None);
    };
    if value == 0 || value > MAX_SAFE_INT {
        return Err(Error::Command(format!(
            "limit must be a positive safe integer (1..={MAX_SAFE_INT})"
        )));
    }
    Ok(Some(value.min(MAX_STREAM_CHUNKS_PER_JOB)))
}

pub(crate) fn parse_receipt(response: &Map, fallback_event: &str) -> Result<JobStreamReceipt> {
    let payload = get(response, "data")
        .and_then(Value::as_map)
        .ok_or_else(|| Error::Serialization("StreamChunk response missing data map".into()))?;
    let seq = get(payload, "seq")
        .and_then(value_as_u64)
        .ok_or_else(|| Error::Serialization("StreamChunk response missing valid seq".into()))?;
    let event = get(payload, "event")
        .and_then(Value::as_str)
        .unwrap_or(fallback_event)
        .to_owned();
    let timestamp = get(payload, "timestamp")
        .and_then(value_as_i64)
        .ok_or_else(|| {
            Error::Serialization("StreamChunk response missing valid timestamp".into())
        })?;
    Ok(JobStreamReceipt {
        seq,
        event,
        timestamp,
    })
}

pub(crate) fn parse_chunk(value: &Value) -> Result<JobStreamChunk> {
    let map = value
        .as_map()
        .ok_or_else(|| Error::Serialization("stream chunk must be a map".into()))?;
    let seq = get(map, "seq")
        .and_then(value_as_u64)
        .ok_or_else(|| Error::Serialization("stream chunk missing valid seq".into()))?;
    let event = get(map, "event")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Serialization("stream chunk missing event".into()))?
        .to_owned();
    let data = get(map, "data").cloned().unwrap_or(Value::Nil);
    let timestamp = get(map, "timestamp")
        .and_then(value_as_i64)
        .ok_or_else(|| Error::Serialization("stream chunk missing valid timestamp".into()))?;
    Ok(JobStreamChunk {
        seq,
        event,
        data,
        timestamp,
    })
}

pub(crate) fn parse_stream_result(response: &Map) -> Result<JobStreamResult> {
    let payload = get(response, "data")
        .and_then(Value::as_map)
        .ok_or_else(|| Error::Serialization("GetJobStream response missing data map".into()))?;
    let chunks = match get(payload, "chunks") {
        None | Some(Value::Nil) => Vec::new(),
        Some(value) => value
            .as_array()
            .ok_or_else(|| Error::Serialization("GetJobStream chunks must be an array".into()))?
            .iter()
            .map(parse_chunk)
            .collect::<Result<Vec<_>>>()?,
    };
    Ok(JobStreamResult {
        chunks,
        closed: get(payload, "closed").and_then(Value::as_bool) == Some(true),
        state: get(payload, "state")
            .and_then(Value::as_str)
            .map(str::to_owned),
        result: get(payload, "result").cloned(),
        error: parse_optional_error(get(payload, "error")),
        truncated: get(payload, "truncated").and_then(Value::as_bool) == Some(true),
    })
}

pub(crate) fn parse_stream_end(frame: &Map, expected_job_id: &str) -> Result<JobStreamEvent> {
    let job_id = get(frame, "jobId")
        .and_then(Value::as_str)
        .unwrap_or(expected_job_id)
        .to_owned();
    let state = get(frame, "state")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Serialization("streamEnd frame missing state".into()))?
        .to_owned();
    Ok(JobStreamEvent::Done {
        job_id,
        state,
        result: get(frame, "result").cloned(),
        error: parse_optional_error(get(frame, "error")),
        truncated: get(frame, "truncated").and_then(Value::as_bool) == Some(true),
    })
}

fn parse_optional_error(value: Option<&Value>) -> Option<String> {
    let value = value?;
    if value.is_nil() {
        return None;
    }
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| Some(value_to_json(value).to_string()))
}
