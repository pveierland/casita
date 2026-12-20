use prost::Message;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

pub fn post(socket: &Path, method: &str, request: &impl Message, timeout_ms: u64) -> Vec<u8> {
    checked_body(exchange(socket, method, request, timeout_ms))
}

pub fn checked_body(mut response: Vec<u8>) -> Vec<u8> {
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

pub fn exchange(socket: &Path, method: &str, request: &impl Message, timeout_ms: u64) -> Vec<u8> {
    let mut peer = UnixStream::connect(socket).unwrap();
    peer.set_read_timeout(Some(Duration::from_millis(timeout_ms + 5000)))
        .unwrap();
    let body = request.encode_to_vec();
    let headers = format!(
        "POST /cargo.storage.v1.StorageService/{method} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/proto\r\nConnect-Protocol-Version: 1\r\nConnect-Timeout-Ms: {timeout_ms}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    peer.write_all(headers.as_bytes()).unwrap();
    peer.write_all(&body).unwrap();
    let mut response = Vec::new();
    peer.read_to_end(&mut response).unwrap();
    response
}
