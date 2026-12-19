# Cargo storage service

The wire contract is Cargo revision `a5ddc8b607fb`,
`src/shared_storage/tier/protocol/storage.proto`, SHA-256
`71dae7a7ca9f00917d8595ed72d1c4e9ce2936b9923fa6cbff5ab5ea048733bb`.
The local copy and generated bindings keep protoc out of normal builds.

With protoc on PATH (tested with 36.2), check generation from this directory.

```sh
sha256sum storage.proto
cargo test generated_bindings -- --ignored
```

To regenerate after a schema update, prefix the test command with
`UPDATE_BINDINGS=1`. Review both files and repeat interoperability tests.

## Foreground operation

Use a trusted private repository and socket directory outside any checkout.
Compiler outputs can execute code. All clients, publishers and users of
these paths must share a trust domain. Run on a local Unix filesystem.

```sh
cargo build --release -p casita-cargo-storage
install -d -m700 "$HOME/.cache/casita-run"
export CARGO_STORAGE_ENDPOINT="$HOME/.cache/casita-run/cargo.sock"
target/release/casita-cargo-storage --repository "$HOME/.cache/casita-repository" \
    --endpoint "$CARGO_STORAGE_ENDPOINT"
```

In a separate shell export the same endpoint and run the experimental
Cargo client with `-Zbuild-cache`. Omit offline and frozen flags for socket
access. Use `--read-only` to deny uploads. The service still opens a writable
local repository to initialize identity and protect reads.

## Trusted startup on Linux

Install the release executable at a trusted absolute path. Configure the
provider only in Cargo home configuration. Substitute absolute paths with
no symlink components. Cargo passes the socket in `CARGO_STORAGE_ENDPOINT`.

```toml
[storage]
provider = "local"

[storage.providers.local]
endpoint = "/home/me/.cache/casita-run/cargo.sock"
command = ["/home/me/bin/casita-cargo-storage", "--repository", "/home/me/.cache/casita-repository"]
```

Cargo serializes startup when the socket is absent and can cancel a slow
startup. It clears the environment and disconnects standard streams.
The ready service stays alive across builds. Prefer foreground operation
when opening the repository takes longer than Cargo's 200 ms deadline.
Send SIGINT or SIGTERM for orderly shutdown. Existing sockets are never
replaced. After a crash, verify the old process has stopped before manually
removing a stale socket.
