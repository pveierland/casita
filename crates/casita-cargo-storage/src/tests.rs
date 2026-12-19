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
    let service = Service;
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
