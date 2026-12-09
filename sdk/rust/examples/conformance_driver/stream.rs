use bunqueue_client::{JobStreamChunk, JobStreamEvent, Queue, Value, json_to_value, value_to_json};
use serde_json::{Map, Value as Json, json};

pub fn parse_stream_chunks(
    request: &Json,
) -> bunqueue_client::Result<Vec<(Option<String>, Value)>> {
    match &request["streamChunks"] {
        Json::Null => Ok(Vec::new()),
        Json::Array(items) => items
            .iter()
            .map(|item| {
                let event = match &item["event"] {
                    Json::Null => None,
                    Json::String(text) => Some(text.clone()),
                    _ => {
                        return Err(bunqueue_client::Error::Command(
                            "streamChunks event must be a string".into(),
                        ));
                    }
                };
                Ok((event, json_to_value(item["data"].clone())))
            })
            .collect(),
        _ => Err(bunqueue_client::Error::Command(
            "streamChunks must be an array".into(),
        )),
    }
}

pub fn get_job_stream(queue: &Queue, request: &Json) -> bunqueue_client::Result<Json> {
    let job_id = request["jobId"].as_str().unwrap_or_default();
    let after_seq = request["afterSeq"].as_u64().unwrap_or(0);
    let limit = request["limit"].as_u64();
    let snap = queue.get_job_stream(job_id, after_seq, limit)?;
    let mut out = Map::from_iter([
        (
            "chunks".into(),
            Json::Array(snap.chunks.iter().map(chunk_json).collect()),
        ),
        ("closed".into(), Json::Bool(snap.closed)),
        ("truncated".into(), Json::Bool(snap.truncated)),
    ]);
    if let Some(state) = snap.state {
        out.insert("state".into(), Json::String(state));
    }
    if let Some(result) = snap.result {
        out.insert("result".into(), value_to_json(&result));
    }
    if let Some(error) = snap.error {
        out.insert("error".into(), Json::String(error));
    }
    Ok(Json::Object(out))
}

pub fn stream_job(queue: &Queue, request: &Json) -> bunqueue_client::Result<Json> {
    let job_id = request["jobId"].as_str().unwrap_or_default();
    let after_seq = request["afterSeq"].as_u64().unwrap_or(0);
    let mut sub = queue.stream_job(job_id, after_seq)?;
    let mut events = Vec::new();
    while let Some(event) = sub.next_event()? {
        let done = matches!(event, JobStreamEvent::Done { .. });
        events.push(event_json(&event));
        if done {
            break;
        }
    }
    sub.close();
    Ok(json!({ "events": events }))
}

fn chunk_json(chunk: &JobStreamChunk) -> Json {
    json!({
        "seq": chunk.seq,
        "event": chunk.event,
        "data": value_to_json(&chunk.data),
        "timestamp": chunk.timestamp,
    })
}

fn event_json(event: &JobStreamEvent) -> Json {
    match event {
        JobStreamEvent::Chunk(chunk) => json!({
            "type": "chunk",
            "seq": chunk.seq,
            "event": chunk.event,
            "data": value_to_json(&chunk.data),
            "timestamp": chunk.timestamp,
        }),
        JobStreamEvent::Done {
            job_id,
            state,
            result,
            error,
            truncated,
        } => {
            let mut out = Map::from_iter([
                ("type".into(), Json::String("done".into())),
                ("jobId".into(), Json::String(job_id.clone())),
                ("state".into(), Json::String(state.clone())),
                ("truncated".into(), Json::Bool(*truncated)),
            ]);
            if let Some(result) = result {
                out.insert("result".into(), value_to_json(result));
            }
            if let Some(error) = error {
                out.insert("error".into(), Json::String(error.clone()));
            }
            Json::Object(out)
        }
    }
}
