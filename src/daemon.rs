//! Local daemon lifecycle for the durable event dispatcher.

#[cfg(unix)]
mod control;
#[cfg(all(test, unix))]
mod lock_tests;

#[cfg(unix)]
use crate::dispatcher::{Dispatcher, DispatcherConfig, HandlerRegistry};
#[cfg(unix)]
use crate::store::Db;
#[cfg(unix)]
use std::fs::{File, OpenOptions};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use thiserror::Error;

#[cfg(unix)]
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

#[cfg(unix)]
#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("daemon I/O failed ({kind})")]
    Io { kind: &'static str },
    #[error("daemon database failed: {0}")]
    Store(#[from] crate::store::SqliteStoreError),
    #[error("another Ember daemon already owns this data directory")]
    AlreadyRunning,
    #[error("refusing to replace a non-socket at the daemon socket path")]
    UnsafeSocketPath,
    #[error("daemon control socket is not available")]
    NotRunning,
    #[error("daemon control request failed: {0}")]
    Control(String),
    #[error("daemon runtime failed: {0}")]
    Runtime(String),
}

#[cfg(unix)]
fn io_error(_: std::io::Error) -> DaemonError {
    DaemonError::Io {
        kind: "filesystem or socket operation",
    }
}

#[cfg(unix)]
struct InstanceLock(File);

#[cfg(unix)]
impl InstanceLock {
    fn acquire(path: &Path) -> Result<Self, DaemonError> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(io_error)?;
        // SAFETY: flock only observes the valid descriptor owned by `file`;
        // closing the File releases the advisory lock on every exit path.
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result != 0 {
            return Err(DaemonError::AlreadyRunning);
        }
        Ok(Self(file))
    }
}

#[cfg(unix)]
impl Drop for InstanceLock {
    fn drop(&mut self) {
        // SAFETY: the descriptor remains valid until this File is dropped.
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

#[cfg(unix)]
fn remove_stale_socket(path: &Path) -> Result<(), DaemonError> {
    use std::os::unix::fs::FileTypeExt;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_socket() => {
            std::fs::remove_file(path).map_err(io_error)
        }
        Ok(_) => Err(DaemonError::UnsafeSocketPath),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    }
}

/// Run the local daemon in the foreground. Its worker stays dormant until a
/// workflow or channel milestone registers event handlers.
#[cfg(unix)]
pub async fn run_foreground() -> Result<(), DaemonError> {
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::UnixListener;
    use tokio::sync::watch;

    let data_dir = crate::config::resolve_data_dir();
    std::fs::create_dir_all(&data_dir).map_err(io_error)?;
    let socket_path = socket_path(&data_dir);
    let lock_path = data_dir.join("ember.lock");
    let _instance_lock = InstanceLock::acquire(&lock_path)?;
    remove_stale_socket(&socket_path)?;

    let db_path = crate::config::resolve_db_path(&data_dir);
    let db = Db::open(&db_path)?;
    let started_at = crate::store::now_unix();
    db.set_daemon_state("instance_pid", &std::process::id().to_string())?;
    db.set_daemon_state("instance_started_at", &started_at.to_string())?;

    let listener = UnixListener::bind(&socket_path).map_err(io_error)?;
    std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))
        .map_err(io_error)?;

    // Keep queued events untouched until workflow/channel handlers are registered.
    let registry = HandlerRegistry::new();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let dispatcher_task = if registry.is_empty() {
        None
    } else {
        let dispatcher =
            Dispatcher::new(db.clone(), registry, DispatcherConfig::from_env());
        Some(tokio::spawn(async move { dispatcher.run(shutdown_rx).await }))
    };
    let mut server_task = tokio::spawn(control::serve(
        listener,
        db.clone(),
        socket_path.clone(),
        shutdown_tx.clone(),
    ));

    let signal_result = tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        result = wait_for_termination() => result,
        result = &mut server_task => match result {
            Ok(result) => result,
            Err(error) => Err(std::io::Error::other(error)),
        },
    };

    let _ = shutdown_tx.send(true);
    if !server_task.is_finished() {
        let server_stop = tokio::time::timeout(Duration::from_secs(1), &mut server_task).await;
        if server_stop.is_err() {
            server_task.abort();
        }
    }
    if let Some(dispatcher_task) = dispatcher_task {
        match tokio::time::timeout(SHUTDOWN_GRACE, dispatcher_task).await {
            Ok(Ok(())) => {}
            Ok(Err(join_error)) => return Err(DaemonError::Runtime(join_error.to_string())),
            Err(_) => {
                return Err(DaemonError::Runtime(
                    "dispatcher did not stop within 30 seconds".into(),
                ));
            }
        }
    }

    db.set_daemon_state("instance_pid", "0")?;
    db.set_daemon_state("instance_started_at", "0")?;
    let _ = std::fs::remove_file(&socket_path);
    signal_result.map_err(io_error)?;
    Ok(())
}

#[cfg(unix)]
async fn wait_for_termination() -> std::io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate())?;
    term.recv().await;
    Ok(())
}

#[cfg(unix)]
fn socket_path(data_dir: &Path) -> PathBuf {
    std::env::var_os("EMBER_DAEMON_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| data_dir.join("ember.sock"))
}

#[cfg(unix)]
pub async fn send_control(
    command: &str,
    limit: Option<usize>,
) -> Result<serde_json::Value, DaemonError> {
    control::send(
        &socket_path(&crate::config::resolve_data_dir()),
        command,
        limit,
    )
    .await
}

#[cfg(not(unix))]
#[derive(Debug, thiserror::Error)]
#[error("the Ember daemon currently requires a Unix-like operating system")]
pub struct DaemonError;

#[cfg(not(unix))]
pub async fn run_foreground() -> Result<(), DaemonError> {
    Err(DaemonError)
}

#[cfg(not(unix))]
pub async fn send_control(
    _command: &str,
    _limit: Option<usize>,
) -> Result<serde_json::Value, DaemonError> {
    Err(DaemonError)
}
