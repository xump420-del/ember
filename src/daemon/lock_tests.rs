use super::{remove_stale_socket, DaemonError, InstanceLock};

#[test]
fn instance_lock_rejects_a_second_owner() {
    let directory = tempfile::tempdir().expect("tempdir");
    let lock_path = directory.path().join("ember.lock");
    let first = InstanceLock::acquire(&lock_path).expect("first lock");
    assert!(matches!(InstanceLock::acquire(&lock_path), Err(DaemonError::AlreadyRunning)));
    drop(first);
    assert!(InstanceLock::acquire(&lock_path).is_ok());
}

#[test]
fn stale_socket_cleanup_refuses_regular_files() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("ember.sock");
    std::fs::write(&path, "not a socket").expect("create regular file");
    assert!(matches!(remove_stale_socket(&path), Err(DaemonError::UnsafeSocketPath)));
}
