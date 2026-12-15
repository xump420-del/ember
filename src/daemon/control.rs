use crate::store::{Db, EventRecord};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

const MAX_REQUEST_BYTES: usize = 64 * 1024;
const DEFAULT_EVENT_LIMIT: usize = 20;
const MAX_EVENT_LIMIT: usize = 100;

#[derive(Debug, Deserialize)]
struct ControlRequest {
    id: u64,
    command: String,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
struct ControlResponse {
    id: u64,
    ok: bool,
    data: Option<Value>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct EventSummary {
    id: i64,
    run_id: Option<String>,
    kind: String,
    status: String,
    attempts: i64,
    last_error: Option<String>,
    created_at: i64,
}

impl From<EventRecord> for EventSummary {
    fn from(event: EventRecord) -> Self {
        Self {
            id: event.id,
            run_id: event.run_id,
            kind: event.kind,
            status: event.status,
            attempts: event.attempts,
            last_error: event.last_error,
            created_at: event.created_at,
        }
    }
}

pub(crate) async fn serve(
    listener: UnixListener,
    db: Db,
    socket_path: PathBuf,
    shutdown: watch::Sender<bool>,
) -> std::io::Result<()> {
    let mut shutdown_rx = shutdown.subscribe();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let db = db.clone();
                let shutdown = shutdown.clone();
                connections.spawn(async move {
                    let _ = handle_connection(stream, db, shutdown).await;
                });
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    drop(listener);
    match std::fs::remove_file(&socket_path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

async fn handle_connection(
    mut stream: UnixStream,
    db: Db,
    shutdown: watch::Sender<bool>,
) -> std::io::Result<()> {
    let mut request_bytes = Vec::new();
    let read_result = {
        let mut reader = BufReader::new(&mut stream);
        reader.take((MAX_REQUEST_BYTES + 1) as u64).read_until(b'\n', &mut request_bytes).await
    };
    if read_result? == 0 || request_bytes.len() > MAX_REQUEST_BYTES {
        return write_response(&mut stream, response_error(0, "empty or oversized request")).await;
    }
    let request = match serde_json::from_slice::<ControlRequest>(&request_bytes) {
        Ok(request) => request,
        Err(_) => return write_response(&mut stream, response_error(0, "invalid JSON request")).await,
    };
    let response = process_request(&db, &request);
    let should_shutdown = request.command == "shutdown" && response.ok;
    write_response(&mut stream, response).await?;
    if should_shutdown {
        let _ = shutdown.send(true);
    }
    Ok(())
}

fn process_request(db: &Db, request: &ControlRequest) -> ControlResponse {
    let result = match request.command.as_str() {
        "status" => status(db),
        "global.pause" => db
            .set_global_paused(true)
            .map(|()| json!({"paused": true}))
            .map_err(|e| e.to_string()),
        "global.resume" => db
            .set_global_paused(false)
            .map(|()| json!({"paused": false}))
            .map_err(|e| e.to_string()),
        "events.tail" => {
            let limit = request
                .limit
                .unwrap_or(DEFAULT_EVENT_LIMIT)
                .clamp(1, MAX_EVENT_LIMIT);
            db.recent_events(limit)
                .map(|events| {
                    json!({"events": events.into_iter().map(EventSummary::from).collect::<Vec<_>>()})
                })
                .map_err(|e| e.to_string())
        }
        "shutdown" => Ok(json!({"stopping": true})),
        _ => Err(format!("unknown command: {}", request.command)),
    };
    match result {
        Ok(data) => ControlResponse {
            id: request.id,
            ok: true,
            data: Some(data),
            error: None,
        },
        Err(error) => ControlResponse {
            id: request.id,
            ok: false,
            data: None,
            error: Some(error),
        },
    }
}

fn status(db: &Db) -> Result<Value, String> {
    let pid = db.get_daemon_state("instance_pid").map_err(|e| e.to_string())?;
    let started_at = db.get_daemon_state("instance_started_at").map_err(|e| e.to_string())?;
    let global_paused = db.is_global_paused().map_err(|e| e.to_string())?;
    let counts = db.event_status_counts().map_err(|e| e.to_string())?;
    Ok(json!({
        "running": true,
        "pid": pid.and_then(|value| value.parse::<u32>().ok()),
        "started_at": started_at.and_then(|value| value.parse::<i64>().ok()),
        "global_paused": global_paused,
        "events": counts,
    }))
}

fn response_error(id: u64, error: &str) -> ControlResponse {
    ControlResponse {
        id,
        ok: false,
        data: None,
        error: Some(error.to_string()),
    }
}

async fn write_response(stream: &mut UnixStream, response: ControlResponse) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(&response).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    stream.write_all(&bytes).await?;
    stream.shutdown().await
}

pub(crate) async fn send(
    socket_path: &std::path::Path,
    command: &str,
    limit: Option<usize>,
) -> Result<Value, crate::daemon::DaemonError> {
    use crate::daemon::DaemonError;

    let mut stream = UnixStream::connect(socket_path).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound || error.kind() == std::io::ErrorKind::ConnectionRefused {
            DaemonError::NotRunning
        } else {
            DaemonError::Control("could not connect to daemon socket".into())
        }
    })?;
    let request = ControlRequest { id: 1, command: command.into(), limit };
    let mut bytes = serde_json::to_vec(&request)
        .map_err(|error| DaemonError::Control(error.to_string()))?;
    bytes.push(b'\n');
    stream.write_all(&bytes).await.map_err(|_| DaemonError::NotRunning)?;
    let mut response_bytes = Vec::new();
    let read = {
        let mut reader = BufReader::new(&mut stream);
        reader.take((MAX_REQUEST_BYTES + 1) as u64).read_until(b'\n', &mut response_bytes).await
    }
    .map_err(|_| DaemonError::NotRunning)?;
    if read == 0 || response_bytes.len() > MAX_REQUEST_BYTES {
        return Err(DaemonError::Control("daemon returned an empty or oversized response".into()));
    }
    let response: ControlResponse = serde_json::from_slice(&response_bytes)
        .map_err(|_| DaemonError::Control("daemon returned invalid JSON".into()))?;
    if response.id != request.id {
        return Err(DaemonError::Control("response id did not match request".into()));
    }
    if !response.ok {
        return Err(DaemonError::Control(response.error.unwrap_or_else(|| "request rejected".into())));
    }
    response.data.ok_or_else(|| DaemonError::Control("daemon response omitted data".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{EnqueueResult, NewEvent};

    fn test_db() -> (tempfile::TempDir, Db) {
        let directory = tempfile::tempdir().expect("tempdir");
        let db = Db::open(&directory.path().join("events.db")).expect("open database");
        (directory, db)
    }

    #[test]
    fn status_reports_pause_and_queue_counts() {
        let (_directory, db) = test_db();
        let event = NewEvent::new(None, "test.kind", "{\"private\":true}", "test-key", 50);
        assert!(matches!(db.enqueue_event(&event).expect("enqueue"), EnqueueResult::Inserted(_)));
        db.set_global_paused(true).expect("pause");
        let response = process_request(&db, &ControlRequest { id: 7, command: "status".into(), limit: None });
        assert!(response.ok);
        assert_eq!(response.id, 7);
        let data = response.data.expect("data");
        assert_eq!(data["global_paused"].as_bool(), Some(true));
        assert_eq!(data["events"]["pending"], 1);
    }

    #[test]
    fn events_tail_does_not_expose_payload_json() {
        let (_directory, db) = test_db();
        let event = NewEvent::new(None, "test.kind", "{\"private\":true}", "test-key", 50);
        db.enqueue_event(&event).expect("enqueue");
        let response = process_request(&db, &ControlRequest { id: 8, command: "events.tail".into(), limit: Some(1) });
        assert!(response.ok);
        let data = response.data.expect("data");
        assert_eq!(data["events"][0]["kind"].as_str(), Some("test.kind"));
        assert!(data["events"][0].get("payload_json").is_none());
    }
}
