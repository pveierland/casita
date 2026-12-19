use prost::Message;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

pub fn post(socket: &Path, method: &str, request: &impl Message) -> Vec<u8> {
    let mut peer = UnixStream::connect(socket).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let body = request.encode_to_vec();
    let headers = format!(
        "POST /cargo.storage.v1.StorageService/{method} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/proto\r\nConnect-Protocol-Version: 1\r\nConnect-Timeout-Ms: 200\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    peer.write_all(headers.as_bytes()).unwrap();
    peer.write_all(&body).unwrap();
    let mut response = Vec::new();
    peer.read_to_end(&mut response).unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    let offset = response
        .windows(4)
        .position(|chunk| chunk == b"\r\n\r\n")
        .unwrap()
        + 4;
    response.split_off(offset)
}
