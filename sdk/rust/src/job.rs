use rmpv::Value;

use crate::wire::{
    MAX_SAFE_INT, Map, command, get, id_string, map, strings, value_as_i64, value_as_u64,
};
use crate::worker_runtime::ActiveLeaseHandle;
use crate::{Connection, KeepJobs, Result};

#[derive(Clone)]
pub struct Job {
    raw: Map,
    token: Option<String>,
    pub(crate) connection: Connection,
    lease: Option<ActiveLeaseHandle>,
}

impl Job {
    pub(crate) fn new(raw: Map, connection: Connection, token: Option<String>) -> Self {
        Self {
            raw,
            token,
            connection,
            lease: None,
        }
    }

    pub(crate) fn new_active(
        raw: Map,
        connection: Connection,
        token: String,
        lease: ActiveLeaseHandle,
    ) -> Self {
        Self {
            raw,
            token: Some(token),
            connection,
            lease: Some(lease),
        }
    }

    pub fn id(&self) -> String {
        get(&self.raw, "id").and_then(id_string).unwrap_or_default()
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    pub fn name(&self) -> String {
        if let Some(name) = get(&self.raw, "name").and_then(Value::as_str) {
            return name.to_owned();
        }
        get(&self.raw, "data")
            .and_then(Value::as_map)
            .and_then(|data| {
                data.iter()
                    .find(|(key, _)| key.as_str() == Some("name"))
                    .and_then(|(_, value)| value.as_str())
            })
            .unwrap_or_default()
            .to_owned()
    }

    /// Modern user payload, or a pre-name-field envelope with its name removed.
    pub fn data(&self) -> Value {
        if get(&self.raw, "name").and_then(Value::as_str).is_some() {
            return get(&self.raw, "data").cloned().unwrap_or(Value::Nil);
        }
        match get(&self.raw, "data") {
            Some(Value::Map(entries))
                if entries.iter().any(|(key, value)| {
                    key.as_str() == Some("name") && value.as_str().is_some()
                }) =>
            {
                Value::Map(
                    entries
                        .iter()
                        .filter(|(key, _)| key.as_str() != Some("name"))
                        .cloned()
                        .collect(),
                )
            }
            Some(value) => value.clone(),
            None => Value::Nil,
        }
    }

    pub fn raw(&self) -> &Map {
        &self.raw
    }

    pub fn state(&self) -> Option<&str> {
        get(&self.raw, "state").and_then(Value::as_str)
    }

    /// Worker name/identity that last processed this job (`None` when unset).
    pub fn processed_by(&self) -> Option<&str> {
        get(&self.raw, "processedBy")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    }

    pub fn attempts_made(&self) -> i64 {
        get(&self.raw, "attempts")
            .and_then(value_as_i64)
            .unwrap_or(0)
    }

    /// Optional per-job rate-limit cost/weight (`None` when omitted for default weight `1`).
    pub fn weight(&self) -> Option<u64> {
        get(&self.raw, "weight")
            .and_then(value_as_u64)
            .filter(|&weight| (1..=MAX_SAFE_INT).contains(&weight))
    }

    /// Completion retention policy reported on this job (`None` when unset).
    pub fn remove_on_complete(&self) -> Option<KeepJobs> {
        get(&self.raw, "removeOnComplete").and_then(KeepJobs::from_value)
    }

    /// Failure retention policy reported on this job (`None` when unset).
    pub fn remove_on_fail(&self) -> Option<KeepJobs> {
        get(&self.raw, "removeOnFail").and_then(KeepJobs::from_value)
    }

    /// Job capability tags attached on enqueue (`Vec::new()` when untagged).
    pub fn tags(&self) -> Vec<String> {
        get(&self.raw, "tags")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn stacktrace(&self) -> Vec<String> {
        get(&self.raw, "stacktrace")
            .map(strings)
            .unwrap_or_default()
    }

    pub fn update_progress(&self, progress: f64, message: Option<&str>) -> Result<()> {
        self.connection.call(command(
            "Progress",
            map([
                ("id", Value::from(self.id())),
                ("progress", Value::from(progress)),
                ("message", message.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        ))?;
        Ok(())
    }

    pub fn log(&self, message: &str, level: Option<&str>) -> Result<()> {
        self.connection.call(command(
            "AddLog",
            map([
                ("id", Value::from(self.id())),
                ("message", Value::from(message)),
                ("level", level.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        ))?;
        Ok(())
    }

    pub fn extend_lock(&self, duration_ms: i64) -> Result<()> {
        self.connection.call(command(
            "ExtendLock",
            map([
                ("id", Value::from(self.id())),
                ("token", self.token_value()),
                ("duration", Value::from(duration_ms)),
            ]),
        ))?;
        Ok(())
    }

    /// Moves this job to delayed state using its bound lock token when active.
    pub fn move_to_delayed(&self, delay_ms: u64) -> Result<()> {
        self.connection.call(command(
            "MoveToDelayed",
            map([
                ("id", Value::from(self.id())),
                ("delay", Value::from(delay_ms)),
                ("token", self.token_value()),
            ]),
        ))?;
        self.mark_transitioned();
        Ok(())
    }

    /// Moves this job back to waiting state using its bound lock token when active.
    pub fn move_to_wait(&self) -> Result<()> {
        self.connection.call(command(
            "MoveToWait",
            map([
                ("id", Value::from(self.id())),
                ("token", self.token_value()),
            ]),
        ))?;
        self.mark_transitioned();
        Ok(())
    }

    /// Moves an active parent job to waiting-children using its bound lock token.
    pub fn move_to_waiting_children(&self) -> Result<bool> {
        let response = self.connection.call(command(
            "MoveToWaitingChildren",
            map([
                ("id", Value::from(self.id())),
                ("token", self.token_value()),
            ]),
        ))?;
        let moved = get(&response, "data")
            .and_then(Value::as_map)
            .and_then(|data| get(data, "moved"))
            .or_else(|| get(&response, "moved"))
            .and_then(Value::as_bool)
            == Some(true);
        if moved {
            self.mark_transitioned();
        }
        Ok(moved)
    }

    /// Updates this job's delay using its bound lock token when active.
    pub fn change_delay(&self, delay_ms: u64) -> Result<()> {
        self.connection.call(command(
            "ChangeDelay",
            map([
                ("id", Value::from(self.id())),
                ("delay", Value::from(delay_ms)),
                ("token", self.token_value()),
            ]),
        ))?;
        self.mark_transitioned();
        Ok(())
    }

    /// Discards this job so it will not be retried, passing its bound lock token when active.
    pub fn discard(&self) -> Result<()> {
        self.connection.call(command(
            "Discard",
            map([
                ("id", Value::from(self.id())),
                ("token", self.token_value()),
            ]),
        ))?;
        self.mark_transitioned();
        Ok(())
    }

    fn token_value(&self) -> Value {
        self.token.clone().map(Value::from).unwrap_or(Value::Nil)
    }

    fn mark_transitioned(&self) {
        if let Some(lease) = &self.lease {
            lease.mark_transitioned();
        }
    }
}
