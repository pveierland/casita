//! Socket benchmark client. Preparation and correctness checks are untimed.
#[path = "../tests/common/mod.rs"]
mod common;
#[path = "../src/wire.rs"]
mod wire;
use common::post;
use prost::Message;
use std::{fs, path::PathBuf, sync::Barrier, time::Instant};
use wire::{Capabilities, Offer, Status, Transfer, TransferResult};

#[derive(Clone, Copy, clap::ValueEnum, Debug)]
enum Case {
    New,
    Present,
    Duplicate,
    Read,
    Hot,
    Index,
    Contended,
    Replay,
    Mixed,
}

#[derive(clap::Parser)]
struct Args {
    endpoint: PathBuf,
    #[arg(value_enum)]
    case: Case,
    bytes: usize,
    workers: usize,
    rounds: usize,
    #[arg(long, default_value_t=200, value_parser=clap::value_parser!(u64).range(1..=5000))]
    timeout_ms: u64,
}

fn main() {
    use clap::Parser;
    use std::os::unix::fs::PermissionsExt;
    let args = Args::parse();
    assert!(args.bytes >= 8 && args.workers > 0 && args.rounds > 0);
    let endpoint = &args.endpoint;
    let reply = post(
        endpoint,
        "GetCapabilities",
        &Offer {
            max_message_bytes: 65536,
            max_token_bytes: 64,
        },
        args.timeout_ms,
    );
    let repository = Capabilities::decode(reply.as_slice()).unwrap().repository;
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(endpoint.parent().unwrap())
        .unwrap();
    let mut requests = Vec::new();
    let mut payloads = Vec::new();
    let method = |i: usize| match args.case {
        Case::Read | Case::Hot => "Get",
        Case::Index | Case::Contended | Case::Replay => "PutIf",
        Case::Mixed => match i % 4 {
            0 | 2 => "Get",
            1 => "Put",
            _ => "PutIf",
        },
        _ => "Put",
    };
    let invoke = |method, request: &Transfer| {
        let body = post(endpoint, method, request, args.timeout_ms);
        let result = TransferResult::decode(body.as_slice()).unwrap();
        if method == "Get" {
            assert_eq!(result.status(), Status::Present);
            assert_eq!(result.size, Some(args.bytes as u64));
            assert_eq!(result.token.is_some(), request.key.starts_with("index/"));
        } else if matches!(args.case, Case::Replay) {
            assert_eq!(result.status(), Status::Conflict);
        } else if matches!(args.case, Case::Contended) {
            assert!(matches!(result.status(), Status::Stored | Status::Conflict));
        } else {
            assert_eq!(result.status(), Status::Stored);
        }
    };
    for i in 0..args.workers * args.rounds {
        let read = method(i) == "Get";
        let kind = if method(i) == "PutIf" {
            "index"
        } else {
            "object"
        };
        let id = match args.case {
            Case::Hot => 0,
            Case::Duplicate | Case::Contended => i / args.workers,
            _ => i,
        };
        let mut data = vec![42; args.bytes];
        data[..8].copy_from_slice(&(id as u64).to_le_bytes());
        let dir = root.path().join(i.to_string());
        std::os::unix::fs::DirBuilderExt::mode(&mut fs::DirBuilder::new(), 0o700)
            .create(&dir)
            .unwrap();
        fs::write(dir.join("data"), &data).unwrap();
        let request = Transfer {
            repository: repository.clone(),
            key: format!("{kind}/{}", blake3::hash(&data)),
            staging: dir.to_str().unwrap().into(),
            expected_token: None,
        };
        if (read && i == id) || (matches!(args.case, Case::Present) && i % 10 != 9) {
            invoke("Put", &request);
        }
        if matches!(args.case, Case::Replay) {
            let original = post(endpoint, "PutIf", &request, args.timeout_ms);
            assert_eq!(
                TransferResult::decode(original.as_slice())
                    .unwrap()
                    .status(),
                Status::Stored
            );
            // Replay a conditional create with different contents. Verify
            // after timing that only the original value can be read back.
            let mut replacement = data.clone();
            replacement[0] ^= 1;
            fs::write(dir.join("data"), replacement).unwrap();
        }
        if read {
            fs::remove_file(dir.join("data")).unwrap();
        }
        requests.push(request);
        payloads.push(data);
    }
    let gate = Barrier::new(args.workers);
    let mut samples = Vec::new();
    let started = Instant::now();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..args.workers)
            .map(|worker| {
                let requests = &requests;
                let gate = &gate;
                let invoke = &invoke;
                scope.spawn(move || {
                    let mut times = Vec::new();
                    gate.wait();
                    for (i, request) in requests
                        .iter()
                        .enumerate()
                        .skip(worker)
                        .step_by(args.workers)
                    {
                        let start = Instant::now();
                        invoke(method(i), request);
                        times.push(start.elapsed().as_nanos());
                    }
                    times
                })
            })
            .collect();
        for handle in handles {
            samples.extend(handle.join().unwrap());
        }
    });
    let wall = started.elapsed();
    for (i, (request, expected)) in requests.iter().zip(payloads).enumerate() {
        let file = PathBuf::from(&request.staging).join("data");
        if method(i) != "Get" {
            fs::remove_file(&file).unwrap();
            invoke("Get", request);
        }
        assert_eq!(fs::read(file).unwrap(), expected);
    }
    println!(
        "{}",
        serde_json::json!({"wall_ns":wall.as_nanos(),"samples_ns":samples})
    );
}
