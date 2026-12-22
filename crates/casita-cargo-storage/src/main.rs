#![forbid(unsafe_code)]

#[cfg(unix)]
mod admin;
#[cfg(unix)]
mod server;

#[cfg(unix)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    server::run()
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Cargo storage requires Unix domain sockets");
    std::process::ExitCode::FAILURE
}
