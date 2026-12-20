#![cfg(unix)]

use std::{
    fs,
    io::{Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn private() -> tempfile::TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(std::env::temp_dir().canonicalize().unwrap())
        .unwrap()
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn socket_lifetime() {
    let root = private();
    let path = root.path().join("storage.sock");
    let launch = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"));
        cmd.arg("--repository")
            .arg(root.path().join("repo"))
            .env_clear()
            .env("CARGO_STORAGE_ENDPOINT", &path)
            .current_dir(root.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd
    };
    let stale = UnixListener::bind(&path).unwrap();
    drop(stale);
    assert!(!launch().status().unwrap().success());
    assert!(path.exists());
    fs::remove_file(&path).unwrap();
    let mut server = Process(launch().spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    let _idle = loop {
        if let Ok(stream) = UnixStream::connect(&path) {
            break stream;
        }
        assert!(Instant::now() < deadline && server.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(!launch().status().unwrap().success());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(||{
 let mut client=UnixStream::connect(&path).unwrap();
 client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
 client.write_all(b"POST /cargo.storage.v1.StorageService/GetCapabilities HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/proto\r\nConnect-Protocol-Version: 1\r\nConnect-Timeout-Ms: 200\r\nContent-Length: 5\r\n\r\n\x08\x80\x02\x10\x40").unwrap();
 let mut reply=Vec::new();
 client.read_to_end(&mut reply).unwrap();
 assert!(reply.starts_with(b"HTTP/1.1 200"));
 });
        }
    });
    assert!(
        Command::new("kill")
            .args(["-TERM", &server.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(server.0.wait().unwrap().success());
    assert!(!path.exists());
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!launch().status().unwrap().success());
    assert!(!path.exists());
}

#[path = "../src/wire.rs"]
mod wire;

use prost::Message;
use std::{path::Path, sync::Barrier};
use wire::{Capabilities, Offer, Status, Transfer, TransferResult};

mod common;
use common::post;

// Two independent processes must agree on both identity and the winning
// version even when the repository is initialized concurrently.
#[test]
fn separate_listeners_share_conditional_publication() {
    let root = private();
    let sockets = ["first", "second"].map(|name| root.path().join(name));
    let mut processes = sockets.each_ref().map(|path| {
        Process(
            Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"))
                .arg("--repository")
                .arg(root.path().join("repo"))
                .arg("--endpoint")
                .arg(path)
                .spawn()
                .unwrap(),
        )
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !sockets.iter().all(|path| UnixStream::connect(path).is_ok()) {
        assert!(Instant::now() < deadline);
        for process in &mut processes {
            assert!(process.0.try_wait().unwrap().is_none());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_one_winner(&sockets, 200);
}

fn transfer(peer: &Path, method: &str, request: &Transfer, timeout_ms: u64) -> TransferResult {
    TransferResult::decode(post(peer, method, request, timeout_ms).as_slice()).unwrap()
}

fn assert_one_winner(sockets: &[std::path::PathBuf; 2], timeout_ms: u64) {
    let offer = Offer {
        max_message_bytes: 65536,
        max_token_bytes: 1024,
    };
    let identities = sockets.each_ref().map(|path| {
        let body = post(path, "GetCapabilities", &offer, timeout_ms);
        Capabilities::decode(body.as_slice()).unwrap().repository
    });
    assert_eq!(identities[0], identities[1]);
    let request = |dir: &Path, expected_token| Transfer {
        key: format!("index/{}", "a".repeat(64)),
        repository: identities[0].clone(),
        staging: dir.to_str().unwrap().into(),
        expected_token,
    };
    let mut expected: Option<String> = None;
    for round in 0..2 {
        let barrier = Barrier::new(2);
        let uploads = [0, 1].map(|i| {
            let dir = private();
            fs::write(dir.path().join("data"), [round, i]).unwrap();
            dir
        });
        let responses = std::thread::scope(|scope| {
            let workers = [0, 1].map(|i| {
                let peer = &sockets[i];
                let barrier = &barrier;
                let request = &request;
                let version = expected.clone();
                let dir = &uploads[i];
                scope.spawn(move || {
                    barrier.wait();
                    transfer(peer, "PutIf", &request(dir.path(), version), timeout_ms).status()
                })
            });
            workers.map(|worker| worker.join().unwrap())
        });
        // Both processes must agree on the same round, payload and new version.
        let observations = sockets.each_ref().map(|peer| {
            let dir = private();
            let hit = transfer(peer, "Get", &request(dir.path(), None), timeout_ms);
            assert_eq!(hit.status(), Status::Present);
            let data = fs::read(dir.path().join("data")).unwrap();
            assert_eq!(data.len(), 2);
            assert_eq!(data[0], round);
            assert!(data[1] < 2);
            assert!(hit.token.is_some());
            assert_ne!(hit.token, expected);
            (data[1] as usize, hit.token)
        });
        assert_eq!(observations[0], observations[1]);
        let [(winner, token), _] = observations;
        assert_eq!(responses[winner], Status::Stored);
        assert_eq!(responses[1 - winner], Status::Conflict);
        expected = token;
    }
}

#[cfg(feature = "s3")]
#[path = "../../casita/tests/support/rustfs.rs"]
mod rustfs;

#[cfg(feature = "s3")]
fn remote_command(fixture: &rustfs::Rustfs, writer: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"));
    fixture.configure(&mut command);
    command.args([
        "--s3-bucket",
        rustfs::BUCKET,
        "--s3-prefix",
        "cargo-cache",
        "--s3-writer",
        writer,
    ]);
    command
}

#[cfg(feature = "s3")]
fn start_remote(fixture: &rustfs::Rustfs, writer: &str, path: &Path) -> Process {
    let mut process = Process(
        remote_command(fixture, writer)
            .args(["--max-timeout-ms", "2000"])
            .arg("--endpoint")
            .arg(path)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    while UnixStream::connect(path).is_err() {
        assert!(Instant::now() < deadline && process.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(5));
    }
    process
}

#[cfg(feature = "s3")]
#[test]
fn remote_listeners_share_conditional_publication() {
    let fixture = rustfs::Rustfs::start();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fixture.create_bucket());
    let root = private();
    let sockets = ["first", "second"].map(|name| root.path().join(name));
    let _first = start_remote(&fixture, "first", &sockets[0]);
    let _second = start_remote(&fixture, "second", &sockets[1]);
    assert_one_winner(&sockets, 2000);
    assert!(
        remote_command(&fixture, "operator")
            .arg("health")
            .status()
            .unwrap()
            .success()
    );
}

#[cfg(feature = "s3")]
#[test]
fn remote_selection_rejects_incomplete_or_ambiguous_configuration() {
    for options in [
        &["--max-timeout-ms", "0"][..],
        &["--max-timeout-ms", "5001"][..],
        &["--s3-prefix", "cache"][..],
        &["--s3-bucket", "bucket", "--s3-prefix", "prefix"][..],
        &[
            "--s3-bucket",
            "bucket",
            "--s3-prefix",
            "prefix",
            "--s3-writer",
            "writer",
            "--repository",
            "/tmp",
        ][..],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"))
            .env_clear()
            .args(options)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
    }
}
