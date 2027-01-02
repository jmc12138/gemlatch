#![cfg(windows)]

#[path = "support/gateway_child.rs"]
mod gateway_child;

use std::fs;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
use windows_sys::Win32::System::Threading::{
    OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
};

const MODE: &str = "GEMLATCH_TEST_GATEWAY_TREE_MODE";
const PID_FILE: &str = "GEMLATCH_TEST_GATEWAY_TREE_PID_FILE";

#[test]
fn simulated_gateway() {
    if std::env::var(MODE).as_deref() != Ok("parent") {
        return;
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "simulated_scheduler", "--nocapture"])
        .env(MODE, "descendant")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Simulate an asynchronous scheduler that outlives its gateway unless
    // the disposable fixture owns its complete process tree.
    let _ = child.wait();
}

#[test]
fn simulated_scheduler() {
    if std::env::var(MODE).as_deref() != Ok("descendant") {
        return;
    }
    fs::write(std::env::var_os(PID_FILE).unwrap(), std::process::id().to_string()).unwrap();
    std::thread::sleep(Duration::from_secs(30));
}

#[test]
fn fixture_drop_kills_own_scheduler_tree() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("scheduler.pid");
    // A separate test process is deliberately outside the gateway's job.
    struct UnrelatedChild(std::process::Child);
    impl Drop for UnrelatedChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let unrelated_file = dir.path().join("unrelated.pid");
    let mut unrelated = UnrelatedChild(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "simulated_scheduler", "--nocapture"])
            .env(MODE, "descendant")
            .env(PID_FILE, &unrelated_file)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let unrelated_deadline = Instant::now() + Duration::from_secs(5);
    while !unrelated_file.is_file() {
        assert!(unrelated.0.try_wait().unwrap().is_none());
        assert!(Instant::now() < unrelated_deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "simulated_gateway", "--nocapture"])
        .env(MODE, "parent")
        .env(PID_FILE, &file)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = gateway_child::GatewayChild::spawn(&mut command).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let pid = loop {
        if let Ok(pid) = fs::read_to_string(&file).and_then(|s| {
            s.trim().parse::<u32>().map_err(std::io::Error::other)
        }) {
            break pid;
        }
        assert!(child.try_wait().unwrap().is_none(), "mock gateway exited before starting scheduler");
        assert!(Instant::now() < deadline, "mock scheduler failed to start");
        std::thread::sleep(Duration::from_millis(20));
    };
    let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    assert!(!handle.is_null(), "mock scheduler already disappeared");
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    assert_eq!(unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) }, WAIT_TIMEOUT);
    drop(child);
    assert_eq!(unsafe { WaitForSingleObject(handle.as_raw_handle(), 2000) }, WAIT_OBJECT_0);
    assert!(unrelated.0.try_wait().unwrap().is_none(), "unrelated process was killed");
}
