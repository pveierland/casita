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

## Shared S3 repository

Build with `cargo build --release -p casita-cargo-storage --features s3`.
Start the service from a trusted supervisor with the standard AWS credential
chain and region set for the service account. Keep credentials and the
repository selection outside the checkout. Configure Cargo with the local
socket endpoint only. All processes for a cache must use the same bucket and
dedicated prefix, each with a distinct writer name.

```sh
target/release/casita-cargo-storage --s3-bucket "$BUCKET" \
    --s3-prefix cargo/team --s3-writer worker-1 --max-timeout-ms 2000 --endpoint "$CARGO_STORAGE_ENDPOINT"
```

The same three S3 options select the repository for administration.
`--read-only` restricts Cargo requests. Identity initialization, coordination
and reader protection still need write access. The only client transport is
the same Cargo Connect protocol on a private Unix socket.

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
casita-cargo-storage --repository /srv/storage status
casita-cargo-storage --repository /srv/storage health
casita-cargo-storage --repository /srv/storage maintain --max-bytes 1073741824
casita-cargo-storage --repository /srv/storage maintain --max-bytes 1073741824 --limit 128 --min-idle-secs 3600 --apply
casita-cargo-storage --repository /srv/storage evict --max-bytes 1073741824 --limit 100
casita-cargo-storage --repository /srv/storage evict --max-bytes 1073741824 --limit 100 --apply
casita-cargo-storage --repository /srv/storage collect
casita-cargo-storage --repository /srv/storage collect --apply
```

Status reports the same repository identity clients see, logical occupancy,
and collection state without reading payloads. Check active pins, collector
ownership, pending deletion batches and the prune fence before maintenance.
These observations may change as other worktrees run.

Health counts corrupt, collectible and unchecked findings separately.
It audits the repository and summarizes cache payload bytes without
printing names. It checks immutable bindings against payload digests and
requires a valid version token for each live index. The repository audit
and cache inspection use separate snapshots. Logical occupancy counts
aliases, unique bytes count each payload once and shared bytes are also
reachable through permanent roots. Reclaimable bytes exclude all other
roots. Active readers can delay physical recovery. Compression, chunk
sharing, packing and metadata affect disk usage.

For scheduled retention, `maintain` previews the oldest eligible roots.
Its default idle window is one hour, based on recorded access. Set
`--min-idle-secs 0` to include recent entries. Applying a pass limits
root removals and orphan index version deletion attempts to 128 each by
default, then tries one repository-wide collection. The limit does not
bound scan or collection work. Check `over_budget_bytes` after each pass.
A deferred collection can be retried with `collect --apply`. Use this
command first after an interrupted local prune so that collection can
resume under the filesystem lock before pruning orphan index versions.
If the repository fails to open or health reports corruption, stop writers
and preserve it for diagnosis. Restore a verified backup or start fresh.
Never delete the catalog or pin ledger by hand.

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

By default the service opens a persistent local repository. The library also supports
memory and experimental S3 WAL repositories. All three provide checked
records for identity, retention and index versions. S3 WAL writes a v5
checkpoint on record changes and accepts at most 32 MiB of encoded records
per repository. Upgrade all writers and readers before enabling cache use.

Run the backend matrix and the isolated remote reopen test with

```console
cargo test -p casita --lib cache::tests::partial_ingest_and_pressure
cargo test -p casita --features s3 --lib cache_identity_survives
```

The second command uses the remote metadata implementation with an in-memory
object store. It makes no claim about network throughput or availability.

By default the service caps Connect calls at 200 ms and respects shorter client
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

### Shared storage operating limits

Use a dedicated prefix in an existing bucket with strongly consistent reads
and conditional writes. Keep object lifecycle rules away from live repository
objects. Restrict the service principal to the trusted bucket and prefix with
permissions to list, read, create, update and delete repository objects.
The repository stores executable build outputs. Keep unrelated trust domains
in separate repositories with independently controlled access.

Upgrade every reader, writer and maintenance process before writing records.
A nonempty application map selects the v5 checkpoint format. Older runners
reject that checkpoint, including a cumulative tail that references it. New
runners continue to read v3 and v4 repositories. Each application update rewrites
the encoded map. The 32 MiB limit includes key and namespace bytes, values,
three 64-bit lengths per record and the 64-bit count. Expect checkpoint cost
to grow with the total retained record set. Monitor entry counts with
`health` and run `evict --max-bytes N --limit 128` before applying with
`--apply`. Eviction releases unchanged bindings. A later `collect --apply`
can reclaim data after active readers release their holds. Logical bytes
are independent of encoded record sizes, pack overhead and WAL history.

Set `--max-timeout-ms` to an integer from 1 to 5000 to override the server
ceiling. Every operation respects the shorter of the client deadline and
server ceiling. A multi-object restore also needs a sufficient overall
prefetch budget. For the shared storage example, add these settings to the
trusted Cargo home configuration of a client supporting both timeouts.

```toml
[storage]
request-timeout-ms = 2000
prefetch-timeout-ms = 5000
```

These settings can lengthen fallback during outages. A timeout can leave a
submitted publication committed. Re-read the index and its token before
retrying. Do not interpret backend errors as authoritative misses. Use
foreground startup, fast local staging and a low-latency connection to the
object store. Stop accepting requests and allow SIGTERM shutdown to flush
leases before routine maintenance. After a crash or prolonged partition,
consult the [shared repository maintenance guide](../../docs/src/content/docs/guides/s3-maintenance.md)
before reclaiming abandoned holds.

### Reproduce the shared storage checks

Run from the repository root with RustFS on PATH. Each invocation starts
a private loopback server and creates a disposable bucket.

```sh
cargo test -p casita-cargo-storage --features s3 --test lifetime remote_
cargo test -p casita --features s3 --test s3_application_api
benchmark run cargo-storage-s3 --profile smoke --output smoke.json
benchmark run cargo-storage-s3 --profile standard --repetitions 3 --output standard.json
```

To include a Cargo build, append `--cargo /absolute/path/to/cargo` to the
smoke command. This requires a client with `-Zbuild-cache`, both timeout
settings above and `storage.build-cache-wait`. The check allows publication
to drain for up to 180 seconds. Run `--request-timeout-ms 200` to exercise
the default request deadline instead of the 2000 ms shared profile. The publisher compiles a dependency from an
isolated local registry. The consumer uses a new Cargo home, checkout and
target directory after restarting the service at the same socket. The check
requires the committed index, correct linked output and no dependency
compilation in the consumer.

The benchmark uses a fresh prefix for each case, checks every transfer,
then audits entry count and logical bytes in a new process. Samples include
per-operation durations, request metrics, process usage and lifecycle times.
The standard matrix covers one and two callers and both sides of buffer
boundaries. Loopback results exclude WAN latency, provider throttling and
real deployment credentials. Measure those separately before deployment.

#### Loopback qualification

One standard run used the release service and socket client on a loaded
Linux host with Rust 1.99.1, RustFS 1.0.1 and a 2000 ms request budget.
All 28 isolated cases passed readback and independent repository audits.
Of 120 timed transfers, 55 took longer than the default 200 ms. The longest
took 1404 ms with two index writers. These observations include scheduler
and filesystem delays. They establish a reason to measure deployment
deadlines locally. They do not establish an S3 latency guarantee.

| 4096-byte operation | One caller, ops/s | Two callers, ops/s |
|---|---:|---:|
| New immutable put | 3.6 | 4.4 |
| Distinct reads | 10.6 | 11.6 |
| Repeated read | 9.7 | 18.6 |
| Conditional index create | 5.3 | 2.2 |

Each caller made five timed requests in these cases. The remaining cases
used three requests per size and operation. Use multiple repetitions on
an idle, representative host before drawing performance conclusions.
