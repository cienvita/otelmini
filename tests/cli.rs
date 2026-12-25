//! The binary itself: options from the environment.

use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_otelmini");

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("a free port")
        .port()
}

#[test]
fn ports_can_be_set_from_the_environment() {
    let api = free_port();
    let mut child = Command::new(BIN)
        .env("OTELMINI_GRPC_PORT", free_port().to_string())
        .env("OTELMINI_HTTP_PORT", free_port().to_string())
        .env("OTELMINI_API_PORT", api.to_string())
        .stderr(Stdio::null())
        .spawn()
        .expect("otelmini starts");
    let started = Instant::now();
    let up = loop {
        if std::net::TcpStream::connect(("127.0.0.1", api)).is_ok() {
            break true;
        }
        if started.elapsed() > Duration::from_secs(10) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    child.kill().expect("otelmini stops");
    child.wait().expect("otelmini exits");
    assert!(up, "nothing listened on the port from OTELMINI_API_PORT");
}

#[test]
fn a_bad_value_in_the_environment_is_an_error() {
    let out = Command::new(BIN)
        .env("OTELMINI_API_PORT", "not-a-port")
        .output()
        .expect("otelmini runs");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("not-a-port"), "{stderr}");
}

#[test]
fn the_command_line_wins_over_the_environment() {
    let out = Command::new(BIN)
        .env("OTELMINI_API_PORT", "not-a-port")
        .args(["--api-port", "also-bad"])
        .output()
        .expect("otelmini runs");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--api-port"), "{stderr}");
    assert!(stderr.contains("also-bad"), "{stderr}");
}
