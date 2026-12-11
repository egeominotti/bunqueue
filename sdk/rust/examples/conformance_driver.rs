use std::collections::HashMap;
use std::io::{self, BufRead, Write};

use bunqueue_client::{
    BulkEntry, Connection, ConnectionOptions, Job, Queue, SchedulerRepeat, SchedulerTemplate,
    Value, json_to_value, value_to_json,
};
use serde_json::{Map, Value as Json, json};

#[path = "conformance_driver/flow.rs"]
mod conformance_flow;
#[path = "conformance_driver/options.rs"]
mod conformance_options;
#[path = "conformance_driver/process.rs"]
mod conformance_process;
#[path = "conformance_driver/stream.rs"]
mod conformance_stream;

struct Driver {
    options: ConnectionOptions,
    queues: HashMap<String, Queue>,
}

impl Driver {
    fn new() -> Self {
        Self {
            options: ConnectionOptions::default(),
            queues: HashMap::new(),
        }
    }

    fn queue(&mut self, name: &str) -> Queue {
        self.queues
            .entry(name.to_owned())
            .or_insert_with(|| Queue::new(name, self.options.clone()))
            .clone()
    }

    fn handle(&mut self, request: &Json) -> bunqueue_client::Result<Json> {
        let op = text(request, "op");
        match op {
            "connect" => {
                self.options.host = text(request, "host").to_owned();
                self.options.port = u16::try_from(number(request, "port", 6789)).unwrap_or(6789);
                self.options.token = request["token"].as_str().map(str::to_owned);
                Ok(json!({}))
            }
            "add" => {
                let job = self.queue(text(request, "queue")).add(
                    text(request, "name"),
                    json_to_value(request["data"].clone()),
                    conformance_options::parse(&request["opts"])?,
                )?;
                Ok(json!({"jobId": job.id()}))
            }
            "addBulk" => {
                let entries = request["entries"]
                    .as_array()
                    .unwrap_or(&Vec::new())
                    .iter()
                    .map(|entry| {
                        Ok(BulkEntry {
                            name: text(entry, "name").to_owned(),
                            data: json_to_value(entry["data"].clone()),
                            options: conformance_options::parse(&entry["opts"])?,
                        })
                    })
                    .collect::<bunqueue_client::Result<Vec<_>>>()?;
                let ids = self.queue(text(request, "queue")).add_bulk(entries)?;
                Ok(json!({"ids": ids}))
            }
            "addFlow" => conformance_flow::add(
                self.options.clone(),
                text(request, "queue"),
                text(request, "parentId"),
                text(request, "childId"),
            ),
            "getJob" => Ok(
                json!({"job": job_view(self.queue("conf-lookup").get_job(text(request, "jobId"))?)}),
            ),
            "getJobByCustomId" => {
                let job = self
                    .queue(text(request, "queue"))
                    .get_job_by_custom_id(text(request, "customId"))?;
                Ok(json!({"job": job.map(|job| json!({"id": job.id()}))}))
            }
            "getState" => {
                Ok(json!({"state": self.queue("conf-lookup").get_state(text(request, "jobId"))?}))
            }
            "getResult" => Ok(
                json!({"result": value_to_json(&self.queue("conf-lookup").get_result(text(request, "jobId"))?)}),
            ),
            "count" => Ok(json!({"count": self.queue(text(request, "queue")).count()?})),
            "isPaused" => Ok(json!({"paused": self.queue(text(request, "queue")).is_paused()?})),
            "pause" => {
                self.queue(text(request, "queue")).pause()?;
                Ok(json!({}))
            }
            "resume" => {
                self.queue(text(request, "queue")).resume()?;
                Ok(json!({}))
            }
            "drain" => Ok(json!({"count": self.queue(text(request, "queue")).drain()?})),
            "promote" => {
                self.queue("conf-lookup").promote(text(request, "jobId"))?;
                Ok(json!({}))
            }
            "upsertScheduler" => {
                let repeat = &request["repeat"];
                let template = &request["template"];
                self.queue(text(request, "queue")).upsert_job_scheduler(
                    text(request, "schedulerId"),
                    SchedulerRepeat {
                        pattern: repeat["pattern"].as_str().map(str::to_owned),
                        every_ms: repeat["every"].as_i64(),
                        limit: repeat["limit"].as_i64(),
                        timezone: repeat["tz"].as_str().map(str::to_owned),
                        immediately: repeat["immediately"].as_bool().unwrap_or(false),
                        skip_if_no_worker: repeat["skipIfNoWorker"].as_bool().unwrap_or(false),
                        skip_missed_on_restart: repeat["skipMissedOnRestart"].as_bool(),
                        prevent_overlap: repeat["preventOverlap"].as_bool(),
                    },
                    SchedulerTemplate {
                        name: template["name"].as_str().map(str::to_owned),
                        data: json_to_value(template["data"].clone()),
                        options: conformance_options::parse(&template["opts"])?,
                    },
                )?;
                Ok(json!({}))
            }
            "getScheduler" => {
                let scheduler = self
                    .queue("conf-lookup")
                    .get_job_scheduler(text(request, "schedulerId"))?;
                Ok(json!({
                    "scheduler": scheduler.map(|raw| value_to_json(&Value::Map(raw)))
                }))
            }
            "removeScheduler" => {
                self.queue("conf-lookup")
                    .remove_job_scheduler(text(request, "schedulerId"))?;
                Ok(json!({}))
            }
            "waitForJob" => Ok(
                json!({"result": value_to_json(&self.queue("conf-lookup").wait_for_job(
                text(request, "jobId"), number(request, "timeoutMs", 30_000)
            )?)}),
            ),
            "getDlqCount" => {
                Ok(json!({"count": self.queue(text(request, "queue")).get_dlq(None)?.len()}))
            }
            "retryDlq" => {
                Ok(json!({"count": self.queue(text(request, "queue")).retry_dlq(None, None)?}))
            }
            "hello" => {
                let connection = Connection::new(self.options.clone());
                let response = connection.hello();
                connection.close();
                let response = response?;
                let protocol_version = map_field(&response, "protocolVersion")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let capabilities = map_field(&response, "capabilities")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                Ok(json!({
                    "protocolVersion": protocol_version,
                    "capabilities": capabilities,
                }))
            }
            "process" => {
                let queue = self.queue(text(request, "queue"));
                conformance_process::process_until(self.options.clone(), &queue, request)?;
                Ok(json!({}))
            }
            "observeLockRenewalFailed" => {
                conformance_process::observe_lock_renewal_failed(self.options.clone(), request)
            }
            "getJobStream" => {
                let queue = self.queue(queue_or_lookup(request));
                conformance_stream::get_job_stream(&queue, request)
            }
            "streamJob" => {
                let queue = self.queue(queue_or_lookup(request));
                conformance_stream::stream_job(&queue, request)
            }
            "close" => {
                for queue in self.queues.values() {
                    queue.close();
                }
                Ok(json!({}))
            }
            _ => Err(bunqueue_client::Error::Command(format!("unknown op: {op}"))),
        }
    }
}

fn map_field<'a>(map: &'a [(Value, Value)], key: &str) -> Option<&'a Value> {
    map.iter()
        .find(|(candidate, _)| candidate.as_str() == Some(key))
        .map(|(_, value)| value)
}

fn job_view(job: Option<Job>) -> Json {
    job.map(|job| {
        let mut fields = Map::from_iter([
            ("id".into(), json!(job.id())),
            ("name".into(), json!(job.name())),
            ("data".into(), value_to_json(&job.data())),
            ("stacktrace".into(), json!(job.stacktrace())),
        ]);
        if let Some(weight) = job.weight() {
            fields.insert("weight".into(), json!(weight));
        }
        if let Some(processed_by) = job.processed_by() {
            fields.insert("processedBy".into(), json!(processed_by));
        }
        Json::Object(fields)
    })
    .unwrap_or(Json::Null)
}

fn text<'a>(value: &'a Json, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn queue_or_lookup(value: &Json) -> &str {
    value["queue"]
        .as_str()
        .filter(|name| !name.is_empty())
        .unwrap_or("conf-lookup")
}

fn number(value: &Json, key: &str, default: i64) -> i64 {
    value[key].as_i64().unwrap_or(default)
}

fn main() {
    let mut driver = Driver::new();
    for line in io::stdin().lock().lines().map_while(Result::ok) {
        let request: Json = serde_json::from_str(&line).unwrap_or(Json::Null);
        let id = request["id"].clone();
        let answer = match driver.handle(&request) {
            Ok(Json::Object(fields)) => {
                let mut out = Map::from_iter([("id".into(), id), ("ok".into(), Json::Bool(true))]);
                out.extend(fields);
                Json::Object(out)
            }
            Ok(_) => json!({"id": id, "ok": true}),
            Err(error) => json!({"id": id, "ok": false, "error": error.to_string()}),
        };
        println!("{answer}");
        io::stdout().flush().ok();
        if text(&request, "op") == "close" {
            break;
        }
    }
}
