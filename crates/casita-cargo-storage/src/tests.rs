use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Exercise the HTTP boundary with hand-framed requests, independently of Hyper.
async fn call(
    service: &Service,
    path: &str,
    body: &[u8],
    version: &str,
    media: &str,
    ms: u64,
) -> Vec<u8> {
    let (mut client, server) = UnixStream::pair().unwrap();
    let service = service.clone();
    let task = tokio::spawn(async move { service.serve_connection(server).await.unwrap() });
    let headers = format!(
        "POST /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: {media}\r\nConnect-Protocol-Version: {version}\r\nConnect-Timeout-Ms: {ms}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    client.write_all(headers.as_bytes()).await.unwrap();
    client.write_all(body).await.unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    task.await.unwrap();
    response
}

#[tokio::test]
async fn framing() {
    let root = tempfile::tempdir().unwrap();
    let service = open(root.path()).await;
    let path = "cargo.storage.v1.StorageService/Get";
    for method in ["GetCapabilities", "Get", "Put", "PutIf"] {
        let response = call(
            &service,
            &format!("cargo.storage.v1.StorageService/{method}"),
            &[0xff],
            "1",
            "application/proto",
            200,
        )
        .await;
        assert!(response.starts_with(b"HTTP/1.1 400"));
        assert!(response.ends_with(br#"{"code":"invalid_argument"}"#));
    }
    for (route, body, version, media, ms, status) in [
        ("other/Get", vec![], "1", "application/proto", 200, 404),
        (path, vec![], "2", "application/proto", 200, 400),
        (path, vec![], "1", "application/json", 200, 415),
        (path, vec![], "1", "application/proto", 0, 504),
        (path, vec![0; MAX_FRAME], "1", "application/proto", 200, 400),
        (
            path,
            vec![0; MAX_FRAME + 1],
            "1",
            "application/proto",
            200,
            429,
        ),
    ] {
        assert!(
            call(&service, route, &body, version, media, ms)
                .await
                .starts_with(format!("HTTP/1.1 {status}").as_bytes())
        );
    }
}

async fn open(path: &std::path::Path) -> Service {
    let repo = casita::Repository::local(path).await.unwrap();
    Service::new(Cache::open(repo).await.unwrap())
}

async fn rpc(service: &Service, method: &str, message: impl Message, status: u16) -> Vec<u8> {
    let response = call(
        service,
        &format!("cargo.storage.v1.StorageService/{method}"),
        &message.encode_to_vec(),
        "1",
        "application/proto",
        200,
    )
    .await;
    assert!(
        response.starts_with(format!("HTTP/1.1 {status}").as_bytes()),
        "{:?}",
        String::from_utf8_lossy(&response)
    );
    let start = response
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .unwrap()
        + 4;
    if status == 200 {
        assert!(
            String::from_utf8_lossy(&response[..start])
                .to_lowercase()
                .contains("content-type: application/proto")
        );
    }
    response[start..].to_owned()
}

async fn negotiate(service: &Service) -> Capabilities {
    let body = rpc(
        service,
        "GetCapabilities",
        Offer {
            max_message_bytes: 512,
            max_token_bytes: 1024,
        },
        200,
    )
    .await;
    Capabilities::decode(body.as_slice()).unwrap()
}

#[tokio::test]
async fn binding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repo");
    let service = open(&path).await;
    let agreement = negotiate(&service).await;
    assert_eq!(agreement.service, "cargo.storage.v1.StorageService");
    assert_eq!(agreement.access(), Access::ReadOnly);
    assert_eq!(agreement.max_message_bytes, 512);
    assert_eq!(agreement.max_token_bytes, 64);
    assert_eq!(negotiate(&service).await, agreement);
    for offer in [
        Offer {
            max_message_bytes: 255,
            max_token_bytes: 64,
        },
        Offer {
            max_message_bytes: 256,
            max_token_bytes: 63,
        },
    ] {
        rpc(&service, "GetCapabilities", offer, 400).await;
    }
    let request = Transfer {
        repository: agreement.repository.clone(),
        ..Default::default()
    };
    for method in ["Put", "PutIf"] {
        rpc(&service, method, request.clone(), 403).await;
    }
    drop(service);
    std::fs::rename(&path, dir.path().join("old")).unwrap();
    let service = open(&path).await;
    assert_ne!(negotiate(&service).await.repository, agreement.repository);
    for method in ["Get", "Put", "PutIf"] {
        let reply = rpc(&service, method, request.clone(), 400).await;
        assert_eq!(reply, br#"{"code":"failed_precondition"}"#);
    }
}

use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

fn private() -> tempfile::TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(std::env::temp_dir().canonicalize().unwrap())
        .unwrap()
}

#[tokio::test]
async fn staging_checks() {
    let temp = private();
    let root = temp.path().to_str().unwrap();
    let path = temp.path().join("data");
    let dir = Staging::open(root).unwrap();
    assert!(dir.upload(1).is_err());
    for invalid in [
        "relative",
        "/../tmp",
        "/./tmp",
        &format!("{root}//"),
        &format!("{root}/."),
    ] {
        assert!(Staging::open(invalid).is_err());
    }
    let link = temp.path().join("link");
    symlink(root, &link).unwrap();
    assert!(Staging::open(link.to_str().unwrap()).is_err());
    fs::write(&path, b"a").unwrap();
    assert!(dir.upload(1).is_err());
    fs::remove_file(link).unwrap();
    assert!(dir.upload(0).is_err());
    assert!(dir.upload(1).is_ok());
    assert!(dir.download().is_err());
    assert_eq!(fs::read(&path).unwrap(), b"a");
    fs::remove_file(&path).unwrap();
    symlink("/dev/null", &path).unwrap();
    assert!(dir.upload(1).is_err());
    fs::remove_file(&path).unwrap();
    let socket = std::os::unix::net::UnixListener::bind(&path).unwrap();
    assert!(dir.upload(1).is_err());
    drop(socket);
    fs::remove_file(&path).unwrap();
    let interrupted = async {
        let mut download = dir.download().unwrap();
        download.file.write_all(b"unfinished").await.unwrap();
        std::future::pending::<()>().await;
    };
    assert!(
        timeout(Duration::from_millis(10), interrupted)
            .await
            .is_err()
    );
    assert!(!path.exists());
    fs::set_permissions(root, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(Staging::open(root).is_err());
}

#[tokio::test]
async fn immutable() {
    let repo = private();
    let service = open(repo.path()).await;
    let temp = private();
    let path = temp.path().join("data");
    let request = Transfer {
        repository: service.repository(),
        key: format!("object/{}", blake3::hash(b"")),
        staging: temp.path().to_str().unwrap().into(),
        expected_token: None,
    };
    let missing = rpc(&service, "Get", request.clone(), 200).await;
    assert_eq!(
        TransferResult::decode(missing.as_slice()).unwrap(),
        result(Status::Missing)
    );
    assert!(!path.exists());
    fs::write(&path, b"x").unwrap();
    assert!(
        service
            .stage(Operation::Put, request.clone())
            .await
            .is_err()
    );
    fs::write(&path, b"").unwrap();
    assert_eq!(
        service
            .stage(Operation::Put, request.clone())
            .await
            .unwrap(),
        result(Status::Stored)
    );
    fs::remove_file(&path).unwrap();
    let present = rpc(&service, "Get", request, 200).await;
    assert_eq!(
        TransferResult::decode(present.as_slice()).unwrap(),
        TransferResult {
            size: Some(0),
            ..result(Status::Present)
        }
    );
    assert_eq!(fs::read(path).unwrap().len(), 0);
    for kind in ["bad/", "object/ABC", "index/../"] {
        assert!(parse_key(kind).is_err());
    }
}

#[tokio::test]
async fn reject_unsafe_or_oversized_uploads_before_reading() {
    let root = private();
    let service = Service::writable(open(root.path()).await.cache);
    let temp = private();
    let dir = temp.path();
    let path = dir.join("data");
    let link = root.path().join("alias");
    symlink(dir.parent().unwrap(), &link).unwrap();
    assert!(Staging::open(link.join(dir.file_name().unwrap()).to_str().unwrap()).is_err());
    #[cfg(target_os = "linux")]
    {
        rustix::fs::mkfifoat(rustix::fs::CWD, &path, rustix::fs::Mode::RUSR).unwrap();
        assert!(
            Staging::open(dir.to_str().unwrap())
                .unwrap()
                .upload(1)
                .is_err()
        );
        fs::remove_file(&path).unwrap();
    }
    let data = fs::File::create(&path).unwrap();
    for (kind, method, limit) in [
        ("object", "Put", 1_u64 << 31),
        ("manifest", "Put", 1 << 24),
        ("index", "PutIf", 1 << 22),
    ] {
        data.set_len(limit + 1).unwrap();
        let request = Transfer {
            repository: service.repository(),
            key: format!("{kind}/{}", hex([7; 32])),
            staging: dir.to_str().unwrap().into(),
            expected_token: None,
        };
        rpc(&service, method, request, 400).await;
    }
}

#[tokio::test]
async fn publication_survives_lost_reply() {
    let repo = private();
    let service = Service::writable(open(repo.path()).await.cache);
    assert_eq!(negotiate(&service).await.access(), Access::ReadWrite);
    let temp = private();
    let path = temp.path().join("data");
    let mut request = Transfer {
        repository: service.repository(),
        key: format!("index/{}", hex([4; 32])),
        staging: temp.path().to_str().unwrap().into(),
        expected_token: None,
    };
    fs::write(&path, b"one").unwrap();
    rpc(&service, "Put", request.clone(), 400).await;
    assert_eq!(
        rpc(&service, "PutIf", request.clone(), 200).await,
        result(Status::Stored).encode_to_vec()
    );
    assert_eq!(
        rpc(&service, "PutIf", request.clone(), 200).await,
        result(Status::Conflict).encode_to_vec()
    );
    fs::remove_file(&path).unwrap();
    let read = rpc(&service, "Get", request.clone(), 200).await;
    let token = TransferResult::decode(read.as_slice())
        .unwrap()
        .token
        .unwrap();
    fs::write(&path, b"two").unwrap();
    request.expected_token = Some(token.clone());
    rpc(&service, "Get", request.clone(), 400).await;
    // Discard the completed response and retry the same request after restart.
    drop(
        service
            .transfer(Operation::PutIf, request.clone())
            .await
            .unwrap(),
    );
    drop(service);
    let service = Service::writable(open(repo.path()).await.cache);
    assert_eq!(
        rpc(&service, "PutIf", request.clone(), 200).await,
        result(Status::Conflict).encode_to_vec()
    );
    fs::remove_file(&path).unwrap();
    request.expected_token = None;
    let read = rpc(&service, "Get", request, 200).await;
    assert_ne!(
        TransferResult::decode(read.as_slice())
            .unwrap()
            .token
            .unwrap(),
        token
    );
    assert_eq!(fs::read(&path).unwrap(), b"two");
}

#[tokio::test]
async fn metrics_are_per_call() {
    let repo = private();
    let log = tempfile::NamedTempFile::new().unwrap();
    let service = open(repo.path()).await.with_metrics(log.reopen().unwrap());
    negotiate(&service).await;
    let rows = fs::read_to_string(log.path()).unwrap();
    let row: serde_json::Value = serde_json::from_str(&rows).unwrap();
    assert_eq!(row["method"], "GetCapabilities");
    assert_eq!(row["outcome"], "capabilities");
    assert_eq!(row["bytes"], 0);
}

#[tokio::test]
async fn busy_uploads_leave_room_for_downloads() {
    let cache = Cache::open(casita::Repository::memory().unwrap())
        .await
        .unwrap();
    let service = Service::writable(cache);
    let _busy = service.uploads.acquire_many(16).await.unwrap();
    let dir = private();
    let request = Transfer {
        repository: service.repository(),
        key: format!("object/{}", hex([42; 32])),
        staging: dir.path().to_str().unwrap().into(),
        expected_token: None,
    };
    let mut waiting = Box::pin(service.stage(Operation::Put, request.clone()));
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("opened staging before admission"),
        result = service.stage(Operation::Get,request) => assert_eq!(result.unwrap().status(),Status::Missing),
    }
}

#[tokio::test]
async fn downloaded_files_are_independent() {
    let cache = Cache::open(casita::Repository::memory().unwrap())
        .await
        .unwrap();
    let data = vec![23; 256 * 1024 + 1];
    let hash = *blake3::hash(&data).as_bytes();
    cache
        .put(
            CacheKey::Object(hash),
            data.len() as u64,
            &mut data.as_slice(),
        )
        .await
        .unwrap();
    let service = Service::new(cache);
    let left = private();
    let right = private();
    let read = |dir: &tempfile::TempDir| {
        service.transfer(
            Operation::Get,
            Transfer {
                repository: service.repository(),
                key: format!("object/{}", hex(hash)),
                staging: dir.path().to_str().unwrap().into(),
                expected_token: None,
            },
        )
    };
    tokio::try_join!(read(&left), read(&right)).unwrap();
    let path = left.path().join("data");
    fs::write(&path, b"changed").unwrap();
    assert_eq!(fs::read(right.path().join("data")).unwrap(), data);
    fs::remove_file(&path).unwrap();
    read(&left).await.unwrap();
    assert_eq!(fs::read(&path).unwrap(), data);
}

#[tokio::test]
async fn buffered_and_streamed_uploads_require_the_complete_digest() {
    let cache = Cache::open(casita::Repository::memory().unwrap())
        .await
        .unwrap();
    let service = Service::writable(cache);
    let temp = private();
    let path = temp.path().join("data");
    for size in [BUFFERED_UPLOAD, BUFFERED_UPLOAD + 1] {
        let bytes = vec![42; size as usize];
        let request = Transfer {
            repository: service.repository(),
            key: format!("object/{}", blake3::hash(&bytes)),
            staging: temp.path().to_str().unwrap().into(),
            expected_token: None,
        };
        fs::write(&path, vec![41; bytes.len()]).unwrap();
        assert!(
            service
                .stage(Operation::Put, request.clone())
                .await
                .is_err()
        );
        fs::write(&path, &bytes).unwrap();
        service
            .stage(Operation::Put, request.clone())
            .await
            .unwrap();
        fs::remove_file(&path).unwrap();
        service.stage(Operation::Get, request).await.unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[tokio::test]
async fn deadline_includes_admission_before_opening_the_upload() {
    let cache = Cache::open(casita::Repository::memory().unwrap())
        .await
        .unwrap();
    let service = Service::writable(cache);
    let _busy = service.uploads.acquire_many(16).await.unwrap();
    let request = Transfer {
        repository: service.repository(),
        key: format!("object/{}", hex([42; 32])),
        staging: String::new(),
        expected_token: None,
    };
    let response = call(
        &service,
        "cargo.storage.v1.StorageService/Put",
        &request.encode_to_vec(),
        "1",
        "application/proto",
        10,
    )
    .await;
    assert!(response.starts_with(b"HTTP/1.1 504"));
}
