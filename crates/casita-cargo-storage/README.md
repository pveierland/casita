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

### Local administration

Start the service using an absolute repository directory and a private
socket directory. SIGINT or SIGTERM stops acceptance and allows active
transfers a bounded grace period. Stop the service first for stable counts.
Run administrative commands locally against an existing cache. They do not
bind a socket or extend the storage protocol.

```console
casita-cargo-storage --repository /srv/storage health
casita-cargo-storage --repository /srv/storage evict --max-bytes 1073741824 --limit 100
casita-cargo-storage --repository /srv/storage evict --max-bytes 1073741824 --limit 100 --apply
casita-cargo-storage --repository /srv/storage collect
casita-cargo-storage --repository /srv/storage collect --apply
```

Health audits the repository and summarizes cache payload bytes without
printing names. It checks immutable bindings against payload digests and
requires a valid version token for each live index. The repository audit
and cache inspection use separate snapshots. Logical occupancy counts
aliases, unique bytes count each payload once and shared bytes are also
reachable through permanent roots. Reclaimable bytes exclude all other
roots. Active readers can delay physical recovery. Compression, chunk
sharing, packing and metadata affect disk usage.

Eviction defaults to a preview. Applying it checks each selected binding
before removal. Recent access updates are coalesced over a minute on
writable reads. Changed bindings can be skipped, so repeat the inspection
afterward. This is a per-pass logical budget for this cache alone.
Collection previews **repository-wide** unreachable data. Applying it also
prunes abandoned cache index tokens. If collection is busy, retry later.
Operations may commit partial progress and are safe to repeat.

For request outcomes use the optional private metrics file. Count missing,
conflict and error outcomes separately. The metrics include opaque keys
and should be protected as sensitive operational data.

### Repository coverage

The service opens a persistent local repository. The library also supports
ephemeral memory repositories. Both require checked application records,
including identity, retention and index versions. A remote S3 WAL repository
does not implement those records, so opening a cache there returns
`Unsupported`. No publications are redirected to a different backend.

Run the supported backend matrix and the isolated remote rejection test with

```console
cargo test -p casita --lib cache::tests::partial_ingest_and_pressure
cargo test -p casita --features s3 --lib cache_requires_application_records
```

The second command uses the remote metadata implementation with an in-memory
object store. It makes no claim about network throughput or availability.

The service caps each Connect call at 200 ms and respects shorter client
deadlines. Queueing consumes this budget. Immutable uploads through 256 KiB
can share a transaction up to 1 MiB. Through 1 MiB the service checks the
staged length and EOF in one blocking job. Larger files stream with a 512 KiB
buffer. A deadline error can race a durable commit. Recheck the index version
before retrying a conditional change.

There are 16 upload and 16 download slots, independently shared by all
connections. A buffered upload keeps its slot while the blocking read runs,
including after cancellation. This caps active buffered reads at 16 MiB
plus EOF probes. Repository memory, queued payloads, streaming buffers
and HTTP connections are separate costs. The upload directory closes once
the service has checked and opened the file. A completed download releases
the verified stream before any policy refresh. A writable service skips
repeated policy checks for the same binding for up to one second.
