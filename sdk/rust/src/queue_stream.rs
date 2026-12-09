use std::collections::VecDeque;

use rmpv::Value;

use crate::job_stream::{
    JobStreamEvent, JobStreamResult, parse_chunk, parse_stream_end, parse_stream_result,
    validate_after_seq, validate_job_id, validate_limit,
};
use crate::stream_io::{best_effort_unsubscribe, read_next_push_frame, subscribe_on_connection};
use crate::wire::{Map, command, get, map};
use crate::{Connection, Error, Queue, Result};

/// Dedicated TCP subscription handle yielding incremental job stream events.
pub struct JobStreamSubscription {
    job_id: String,
    connection: Connection,
    last_seen_seq: u64,
    buffered: VecDeque<Map>,
    finished: bool,
    closed: bool,
}

impl JobStreamSubscription {
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    pub fn last_seen_seq(&self) -> u64 {
        self.last_seen_seq
    }

    /// Reads the next chunk or terminal `Done` event, returning `Ok(None)` after `Done` or close.
    pub fn next_event(&mut self) -> Result<Option<JobStreamEvent>> {
        if self.finished || self.closed {
            return Ok(None);
        }
        loop {
            let frame = if let Some(buffered) = self.buffered.pop_front() {
                buffered
            } else {
                match read_next_push_frame(&self.connection) {
                    Ok(frame) => frame,
                    Err(error) => {
                        self.finish_and_close_immediately();
                        return Err(error);
                    }
                }
            };
            match self.classify_frame(&frame) {
                Ok(Some(event)) => {
                    if matches!(event, JobStreamEvent::Done { .. }) {
                        self.finish_and_close_immediately();
                    }
                    return Ok(Some(event));
                }
                Ok(None) => continue,
                Err(error) => {
                    self.finish_and_close_immediately();
                    return Err(error);
                }
            }
        }
    }

    /// Sends a best-effort `UnsubscribeJobStream` if still active and closes the connection.
    pub fn close(mut self) {
        self.close_inner();
    }

    fn finish_and_close_immediately(&mut self) {
        self.finished = true;
        self.closed = true;
        self.connection.close();
    }

    fn close_inner(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if !self.finished && self.connection.is_connected() {
            best_effort_unsubscribe(&self.connection, &self.job_id);
        }
        self.finished = true;
        self.connection.close();
    }

    fn classify_frame(&mut self, frame: &Map) -> Result<Option<JobStreamEvent>> {
        match get(frame, "type").and_then(Value::as_str) {
            Some("stream") => {
                let frame_job_id = get(frame, "jobId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Serialization("stream frame missing jobId".into()))?;
                if frame_job_id != self.job_id {
                    return Ok(None);
                }
                let raw_chunk = get(frame, "chunk")
                    .ok_or_else(|| Error::Serialization("stream frame missing chunk".into()))?;
                let chunk = parse_chunk(raw_chunk)?;
                if chunk.seq <= self.last_seen_seq {
                    return Ok(None);
                }
                self.last_seen_seq = chunk.seq;
                Ok(Some(JobStreamEvent::Chunk(chunk)))
            }
            Some("streamEnd") => {
                let frame_job_id = get(frame, "jobId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Serialization("streamEnd frame missing jobId".into()))?;
                if frame_job_id != self.job_id {
                    return Ok(None);
                }
                Ok(Some(parse_stream_end(frame, &self.job_id)?))
            }
            Some("event") => Ok(None),
            _ => Err(Error::Serialization(
                "unexpected frame on job stream subscription".into(),
            )),
        }
    }
}

impl Iterator for JobStreamSubscription {
    type Item = Result<JobStreamEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_event().transpose()
    }
}

impl Drop for JobStreamSubscription {
    fn drop(&mut self) {
        self.close_inner();
    }
}

impl Queue {
    /// Fetches a snapshot of stream chunks after `after_seq` (with optional bounded `limit`).
    pub fn get_job_stream(
        &self,
        job_id: &str,
        after_seq: u64,
        limit: Option<u64>,
    ) -> Result<JobStreamResult> {
        validate_job_id(job_id)?;
        validate_after_seq(after_seq)?;
        let normalized_limit = validate_limit(limit)?;
        let response = self.call(command(
            "GetJobStream",
            map([
                ("id", Value::from(job_id)),
                ("afterSeq", Value::from(after_seq)),
                (
                    "limit",
                    normalized_limit.map(Value::from).unwrap_or(Value::Nil),
                ),
            ]),
        ))?;
        parse_stream_result(&response)
    }

    /// Opens a dedicated connection and subscribes to live/replayed job stream events.
    pub fn stream_job(&self, job_id: &str, after_seq: u64) -> Result<JobStreamSubscription> {
        validate_job_id(job_id)?;
        validate_after_seq(after_seq)?;
        let connection = Connection::new(self.connection.options().clone());
        match subscribe_on_connection(&connection, job_id, after_seq) {
            Ok(buffered) => Ok(JobStreamSubscription {
                job_id: job_id.to_owned(),
                connection,
                last_seen_seq: after_seq,
                buffered,
                finished: false,
                closed: false,
            }),
            Err(error) => {
                connection.close();
                Err(error)
            }
        }
    }
}
