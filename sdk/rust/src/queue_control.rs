use rmpv::Value;

use crate::wire::{command, get, map, map_with_nil, value_as_i64};
use crate::{Queue, Result};

impl Queue {
    pub fn pause(&self) -> Result<()> {
        self.unit("Pause", map([("queue", Value::from(self.name.clone()))]))
    }

    pub fn resume(&self) -> Result<()> {
        self.unit("Resume", map([("queue", Value::from(self.name.clone()))]))
    }

    pub fn is_paused(&self) -> Result<bool> {
        let response = self.call(command(
            "IsPaused",
            map([("queue", Value::from(self.name.clone()))]),
        ))?;
        Ok(get(&response, "paused").and_then(Value::as_bool) == Some(true))
    }

    pub fn drain(&self) -> Result<i64> {
        let response = self.call(command(
            "Drain",
            map([("queue", Value::from(self.name.clone()))]),
        ))?;
        Ok(get(&response, "count").and_then(value_as_i64).unwrap_or(0))
    }

    pub fn clean(&self, grace_ms: i64, limit: i64, state: &str) -> Result<Vec<String>> {
        let response = self.call(command(
            "Clean",
            map([
                ("queue", Value::from(self.name.clone())),
                ("grace", Value::from(grace_ms)),
                ("limit", Value::from(limit)),
                ("state", Value::from(state)),
            ]),
        ))?;
        Ok(get(&response, "ids")
            .map(crate::wire::strings)
            .unwrap_or_default())
    }

    pub fn obliterate(&self) -> Result<()> {
        self.unit(
            "Obliterate",
            map([("queue", Value::from(self.name.clone()))]),
        )
    }

    pub fn remove(&self, id: &str) -> Result<()> {
        self.unit("Cancel", map([("id", Value::from(id))]))
    }

    pub fn promote(&self, id: &str) -> Result<()> {
        self.unit("Promote", map([("id", Value::from(id))]))
    }

    pub fn retry_job(&self, id: &str) -> Result<()> {
        self.unit("MoveToWait", map([("id", Value::from(id))]))
    }

    pub fn change_priority(&self, id: &str, priority: i64) -> Result<()> {
        self.unit(
            "ChangePriority",
            map([("id", Value::from(id)), ("priority", Value::from(priority))]),
        )
    }

    pub fn change_delay(&self, id: &str, delay_ms: i64) -> Result<()> {
        self.unit(
            "ChangeDelay",
            map([("id", Value::from(id)), ("delay", Value::from(delay_ms))]),
        )
    }

    pub fn update_job_data(&self, id: &str, data: Value) -> Result<()> {
        self.unit(
            "Update",
            map_with_nil([("id", Value::from(id)), ("data", data)]),
        )
    }

    pub fn move_to_delayed(&self, id: &str, delay_ms: u64, token: Option<&str>) -> Result<()> {
        self.unit(
            "MoveToDelayed",
            map([
                ("id", Value::from(id)),
                ("delay", Value::from(delay_ms)),
                ("token", token.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        )
    }

    pub fn move_to_wait(&self, id: &str, token: Option<&str>) -> Result<()> {
        self.unit(
            "MoveToWait",
            map([
                ("id", Value::from(id)),
                ("token", token.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        )
    }

    pub fn move_to_waiting_children(&self, id: &str, token: Option<&str>) -> Result<bool> {
        let response = self.call(command(
            "MoveToWaitingChildren",
            map([
                ("id", Value::from(id)),
                ("token", token.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        ))?;
        Ok(get(&response, "data")
            .and_then(Value::as_map)
            .and_then(|data| get(data, "moved"))
            .or_else(|| get(&response, "moved"))
            .and_then(Value::as_bool)
            == Some(true))
    }

    pub fn discard(&self, id: &str, token: Option<&str>) -> Result<()> {
        self.unit(
            "Discard",
            map([
                ("id", Value::from(id)),
                ("token", token.map(Value::from).unwrap_or(Value::Nil)),
            ]),
        )
    }

    pub(crate) fn unit(&self, name: &str, fields: crate::wire::Map) -> Result<()> {
        self.call(command(name, fields))?;
        Ok(())
    }
}
