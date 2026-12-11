use rmpv::Value;

use crate::wire::{Map, command, get, id_string, map};
use crate::{BulkEntry, Connection, ConnectionOptions, Error, Job, JobOptions, Result};

#[derive(Clone)]
pub struct Queue {
    pub name: String,
    pub(crate) connection: Connection,
    owns_connection: bool,
}

impl Queue {
    pub fn new(name: impl Into<String>, options: ConnectionOptions) -> Self {
        Self {
            name: name.into(),
            connection: Connection::new(options),
            owns_connection: true,
        }
    }

    pub fn with_connection(name: impl Into<String>, connection: Connection) -> Self {
        Self {
            name: name.into(),
            connection,
            owns_connection: false,
        }
    }

    pub fn add(&self, name: impl Into<String>, data: Value, options: JobOptions) -> Result<Job> {
        let name = name.into();
        let wire_opts = options.to_wire(false)?;
        let mut fields = Vec::with_capacity(3 + wire_opts.len());
        fields.push((Value::from("queue"), Value::from(self.name.clone())));
        fields.push((Value::from("name"), Value::from(name.as_str())));
        fields.push((Value::from("data"), data.clone()));
        fields.extend(wire_opts);
        let response = self.call(command("PUSH", fields))?;
        let id = get(&response, "id")
            .and_then(id_string)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| Error::Serialization("PUSH response missing valid job id".into()))?;
        let mut raw = Vec::with_capacity(6);
        raw.push((Value::from("id"), Value::from(id)));
        raw.push((Value::from("queue"), Value::from(self.name.clone())));
        raw.push((Value::from("name"), Value::from(name)));
        raw.push((Value::from("data"), data));
        if let Some(weight) = options.weight.filter(|&weight| weight > 1) {
            raw.push((Value::from("weight"), Value::from(weight)));
        }
        if let Some(policy) = options.effective_remove_on_complete() {
            raw.push((Value::from("removeOnComplete"), policy.to_value()));
        }
        if let Some(policy) = options.effective_remove_on_fail() {
            raw.push((Value::from("removeOnFail"), policy.to_value()));
        }
        if !options.tags.is_empty() {
            raw.push((
                Value::from("tags"),
                Value::Array(options.tags.into_iter().map(Value::from).collect()),
            ));
        }
        Ok(Job::new(raw, self.connection.clone(), None))
    }

    pub fn add_bulk(&self, entries: Vec<BulkEntry>) -> Result<Vec<String>> {
        let had_entries = !entries.is_empty();
        let jobs = entries
            .into_iter()
            .map(|entry| {
                let wire_opts = entry.options.to_wire(true)?;
                let mut fields = Vec::with_capacity(2 + wire_opts.len());
                fields.push((Value::from("name"), Value::from(entry.name)));
                fields.push((Value::from("data"), entry.data));
                fields.extend(wire_opts);
                Ok(Value::Map(fields))
            })
            .collect::<Result<Vec<_>>>()?;
        let response = self.call(command(
            "PUSHB",
            map([
                ("queue", Value::from(self.name.clone())),
                ("jobs", Value::Array(jobs)),
            ]),
        ))?;
        let raw_ids = get(&response, "ids")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::Serialization("PUSHB response missing ids array".into()))?;
        let mut ids = Vec::with_capacity(raw_ids.len());
        for raw_id in raw_ids {
            let id = id_string(raw_id)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    Error::Serialization("PUSHB response contains invalid job id".into())
                })?;
            ids.push(id);
        }
        if had_entries && ids.is_empty() {
            return Err(Error::Serialization(
                "PUSHB response returned no ids for non-empty batch".into(),
            ));
        }
        Ok(ids)
    }

    pub fn close(&self) {
        if self.owns_connection {
            self.connection.close();
        }
    }

    pub(crate) fn call(&self, command: Map) -> Result<Map> {
        self.connection.call(command)
    }
}

#[cfg(test)]
pub(crate) fn job_payload(name: &str, data: Value) -> Value {
    Value::Map(vec![
        (Value::from("name"), Value::from(name)),
        (Value::from("data"), data),
    ])
}
