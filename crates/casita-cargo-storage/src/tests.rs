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
