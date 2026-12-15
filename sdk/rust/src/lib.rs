//! Official synchronous Rust SDK for bunqueue's TCP protocol.
//!
//! The broker owns scheduling, retry, DLQ, and persistence semantics. This
//! crate provides typed producer, worker, administration, and flow APIs.

mod backoff;
mod connection;
mod connection_connect;
mod connection_frame;
mod connection_io;
mod error;
mod flow;
mod flow_commit;
mod flow_plan;
mod job;
mod job_stream;
mod keep_jobs;
mod keep_jobs_serde;
mod options;
mod options_cron;
mod queue;
mod queue_admin;
mod queue_control;
mod queue_query;
mod queue_stream;
mod stream_io;
mod telemetry;
mod transport;
mod wire;
mod wire_depth;
mod worker;
mod worker_ack_batch;
mod worker_ack_outcome;
mod worker_backoff;
mod worker_leases;
mod worker_lifecycle;
mod worker_limits;
mod worker_name;
mod worker_options;
mod worker_outcome;
mod worker_pool;
mod worker_pool_sync;
mod worker_pull;
mod worker_runtime;
mod worker_state;

#[cfg(test)]
mod backoff_strategy_tests;
#[cfg(test)]
mod error_tests;
#[cfg(test)]
mod flow_plan_boundary_tests;
#[cfg(test)]
mod flow_plan_tests;
#[cfg(test)]
mod job_stream_tests;
#[cfg(test)]
mod keep_jobs_tests;
#[cfg(test)]
mod name_data_tests;
#[cfg(test)]
mod options_tests;
#[cfg(test)]
mod queue_stream_tests;
#[cfg(test)]
mod real_test_broker;
#[cfg(test)]
mod telemetry_tests;
#[cfg(test)]
mod transport_perf_tests;
#[cfg(test)]
mod wire_tests;
#[cfg(test)]
mod worker_ack_batch_tests;
#[cfg(test)]
mod worker_ack_fallback_tests;
#[cfg(test)]
mod worker_ack_outcome_tests;
#[cfg(test)]
mod worker_join_tests;
#[cfg(test)]
mod worker_keep_jobs_tests;
#[cfg(test)]
mod worker_lock_renewal_tests;
#[cfg(test)]
mod worker_name_tests;
#[cfg(test)]
mod worker_perf_drain_tests;
#[cfg(test)]
mod worker_perf_pool_tests;
#[cfg(test)]
mod worker_pool_shutdown_tests;
#[cfg(test)]
mod worker_pool_tests;
#[cfg(test)]
mod worker_rereg_tests;
#[cfg(test)]
mod worker_skeptic_tests;

pub use connection::{Connection, ConnectionOptions, TlsOptions};
pub use error::{Error, ProcessError, Result};
pub use flow::{ChainStep, FlowJob, FlowNode, FlowProducer};
pub use job::Job;
pub use job_stream::{
    DEFAULT_STREAM_EVENT, JobStreamChunk, JobStreamEvent, JobStreamReceipt, JobStreamResult,
    MAX_STREAM_CHUNK_BYTES, MAX_STREAM_CHUNKS_PER_JOB, MAX_STREAM_EVENT_LENGTH,
};
pub use keep_jobs::KeepJobs;
pub use options::{Backoff, BulkEntry, Deduplication, JobOptions};
pub use queue::Queue;
pub use queue_admin::{SchedulerRepeat, SchedulerTemplate};
pub use queue_stream::JobStreamSubscription;
pub use rmpv::Value;
pub use telemetry::{TelemetryCallback, TelemetryEvent};
pub use wire::{MAX_FRAME_SIZE, Message, PROTOCOL_VERSION, json_to_value, value_to_json};
pub use worker::{
    BackoffStrategy, LockRenewalFailedCallback, LocksRenewedCallback, Processor, Worker,
    WorkerOptions,
};
