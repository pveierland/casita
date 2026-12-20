# Cargo worktrees

The smoke case runs with stock Cargo, without network or a service. Build
the dedicated service in release mode for the provider comparison. Use
a nightly Cargo with the experimental storage client and one matched rustc.

```sh
python3 -m benchmarks.cli run cargo-worktrees --output smoke.json
python3 -m benchmarks.cli run cargo-worktrees --cargo "$CLIENT" --trim \
  --service "$SERVER" --providers off,local,directory,persistent,launched,unavailable \
  --require-hit --repetitions 5 --output providers.json
```

Each round shuffles provider order with a fixed seed. A deterministic local
registry supplies exact sources. Builds use separate checkout paths, homes,
targets and build directories. The producer runs first. Its checkout and
home are deleted and the service is restarted before the consumer runs.
Every build binary must report all linked library values, its private path
and marker before a following invocation can establish freshness. Use
`--require-hit` for small interoperability fixtures. Omit it for pressure
tests to measure incomplete restoration. The off control disables the cache
and local enables it with no shared provider. Neither should transfer data.

Use `--work check`, `--work 'test --no-run'` or `--work 'build --release'`
to vary work. Check and test compilation exercise command counts and
freshness only. Vary `--jobs`, `--libraries` (including 272), and `--payload`
in bytes per library. Storage counts distinct device/inode pairs once per
tree. Allocated bytes cannot distinguish shared extents on copy-on-write
filesystems. The repository is included in the whole-tree totals.

For richer dependency graphs, `cargo_worktree_fixtures.generate_synthetic`
generates the small pinned six-member workspace with deterministic build
script, or medium and large trees requiring lock generation. The historical
Casita graph at `2a04b98baf460bd117ef7f53c4f544f1839af701` pairs with
`fixtures/cargo-worktrees/casita.Cargo.lock`. Supply dependencies separately.

Add `--metrics` with an instrumented service to append per-request JSON
to a private file and retain those calls alongside each Cargo invocation.
This also captures Cargo's own flush summaries. Compare completed verified
bytes (present or stored) with command counts, pending intents and repository
growth. Deduplication and metadata make physical growth differ from bytes
transferred. A method the client never attempted has no service record.
Entries are assigned by response completion, so delayed operations can
cross sample boundaries. Disable instrumentation for matched timing runs.

Queue measures waiting for the publication lock. Staging measures checking
and opening caller files. Payload includes streamed reads, hashing and
blob staging. Verification covers post-stream checks. Flush covers payload
flush or catalog preparation. Commit covers the durable metadata operation.
A verified download includes both stream verification and writing staging.
Failures and deadlines may have incomplete phase data. Treat these as
overlapping intervals. Elapsed time excludes the diagnostic append itself.

Per-phase summaries report median, nearest-rank p95 and population standard
deviation. On Linux, the runner samples RSS, CPU and descriptor count of
Cargo and the foreground server every 10 ms. Samples can miss short peaks.
Child CPU includes the compiler. Resource samples are absent on systems
without procfs and for detached servers.

## Concurrent and interrupted worktrees

```sh
cargo build --release -p casita-cargo-storage --example evict_object
python3 benchmarks/suites/cargo_matrix.py --cargo "$CLIENT" --service "$SERVER" \
  --groups controls,work,parallel,payload,pressure,recovery \
  --evict target/release/examples/evict_object --output matrix
```

Use a fresh output directory. The matrix records every command and failure.
Select groups independently. The work group includes an explicitly trusted
workspace script which only watches its own source and emits a constant
answer. The pressure group covers 31–33, 127–129, 255–257 and 272 libraries.
These straddle channel, lookup and deferred-upload capacities in the pinned
client. Counts of libraries do not predict queue occupancy.

For clients that cap distinct prefetch keys and pending publications at
4,096, run the larger cases separately with `--groups large --jobs 5`.
This group builds 4,095, 4,096 and 4,097 libraries in separate repositories
and checks the executable's output for every library in each checkout.
Check the pending count and committed indexes before interpreting a
difference as a limit on publication. The writer can drain its backlog
during compilation.

For a single case, use the worktree runner with `--providers persistent`,
`--trim --metrics` and `--scenario`. Identical and divergent writers wait
at a barrier after obtaining their lockfiles. Compare 1, 2, 4, 8, 16
clients using `--clients`, with and without `--shared-home`. Each pending
writer gets a replay. A new reader for each distinct input must execute the
right code. Add `--require-hit` to require full restoration. Concurrent rows
omit child CPU because process-wide accounting cannot separate writers.
Count service calls once at the sample level.

The edit scenario changes and reverts a tracked environment input.
Read-only checks that changed input compiles without uploads. Partial removes
one published object reference while the server is stopped. Death kills
the service after the writer exits. Drop, cancel and replacement forward
real requests through a private socket and intercept a successful conditional
write response. Drop closes the connection, cancel kills Cargo before
delivery and replacement disconnects retries to leave a pending intent.
The replacement starts a fresh repository at the original client address
and rejects any replay into that destination. Faults are correctness probes.
Their forwarding and synchronization overhead precludes latency comparisons.

## Locked projects and source recovery

Use `benchmark run cargo-projects` for the stand-alone linked-library smoke
test. For larger runs supply a clean source tree with its matching lockfile
and a local registry containing the required archives and index. Supply
`--git-db` for Casita to seed only Cargo's git database. Keep the registry
and source snapshot constant across providers.

For a short-lived producer with a writable provider, add
`--publication-wait 30` to request up to 30 seconds of delivery time.
Only the producer uses this setting. Its reported wall time includes that
wait. The runner requires a successful completion report and an empty local
retry queue before deleting the producer. Use a client supporting
`storage.build-cache-wait`. Omit this option to measure default delivery.
Check the consumer command count separately to establish actual reuse.

```sh
python3 -m benchmarks.cli run cargo-projects --project pulldown-cmark \
  --cargo "$CLIENT" --registry "$REGISTRY" --source "$SOURCE" \
  --mode directory --output pulldown-directory.json
python3 -m benchmarks.cli run cargo-projects --project casita \
  --cargo "$CLIENT" --registry "$REGISTRY" --source "$SOURCE" \
  --git-db "$DB" --mode persistent --service "$SERVER" --output service.json
python3 -m benchmarks.cli run cargo-projects --project cargo \
  --cargo "$CLIENT" --registry "$REGISTRY" --source "$SOURCE" \
  --mode off --output cargo.json
python3 -m benchmarks.cli run cargo-projects --source-recovery \
  --cargo "$CLIENT" --service "$SERVER" --output sources.json
```

The real-project runner checks the exact library argument in the application
compiler invocation, runs the resulting executable and requires zero warm
compiler commands. The source case uses an ephemeral loopback sparse index.
It deletes the seed home, disables archive downloads, restarts the service
read-only, and requires a verified service read while fetching into an empty
home. Then it shuts down both listeners and builds offline using ordinary
Cargo. Index access during the fresh fetch remains intentional.

See the [workload pins and samples](reports/cargo-worktrees/README.md).

### Socket throughput

Run `python3 -m benchmarks.suites.cargo_storage --profile standard --repetitions 3`
from the repository root. Supply `--service PATH --client PATH` for prebuilt
binaries (the client is the storage_client example). Use `--case new --bytes 4096
--workers 8 --rounds 20` to isolate one load. Every run starts a fresh local
repository. Wall time includes thread startup and socket setup, excludes input
preparation and byte-for-byte readback. CPU includes both processes, setup and
verification. Successful samples require every RPC to meet the service budget.

The smoke profile checks every workload. The standard profile includes
concurrency below, at and above the 16 active requests per direction, and sizes
on both sides of the staging, read-ahead and download buffer boundaries.

| Case | Timed operation |
| --- | --- |
| new | Put a unique object |
| present | Put unique keys with nine in each full ten already stored |
| duplicate | Put a distinct object per round with the same sequence at all workers |
| read | Get each preloaded object once |
| hot | Get one preloaded object into separate private directories |
| index | Create separate opaque indexes with absent expectations |
| replay | Retry absent-only creates for preloaded indexes with different bytes |
| contended | Race to create the same index with one winner per round |
| mixed | Interleave reads, immutable writes and conditional creates |

For replay, seeding and readback are untimed. The client requires a conflict
for every retry and verifies the original contents after all workers finish.
Use the same client for both service builds and compare fresh creates too.

```sh
python3 -m benchmarks.cli run cargo-storage --case replay --workers 4 --rounds 16 --bytes 4096 --repetitions 3 --output replay.json
```

For example, to compare staging and repository devices, use a writable tmpfs
mount for one of the two runs. The same pair of prebuilt binaries can be
supplied to both invocations. Each run creates a disposable subdirectory.

```sh
python3 -m benchmarks.cli run cargo-storage --case hot --bytes 1048576 --workers 1 --repetitions 3 --output same.json
python3 -m benchmarks.cli run cargo-storage --case hot --bytes 1048576 --workers 1 --repetitions 3 --repository-parent /dev/shm --output split.json
```

Check `same_device` before interpreting a cross-device comparison. The local
store supplies authenticated streams from chunk storage. There is no raw
verified payload file to reflink. A successful download always materializes
an independent staging file.

Worker threads synchronize once before sending requests. Each RPC uses a
new connection. Generated payloads are compressible, with an eight-byte
sequence number followed by a repeated byte. The client retains expected
bytes for every operation until readback. Size custom runs accordingly.
Percentiles use nearest rank on client latency. The report includes raw
nanoseconds, method and outcome checks, throughput in operations and bytes
per second, and binary SHA-256 digests. On Linux the service process samples
and I/O counter deltas also include seeding and validation. Sampling every
10 ms can miss short peaks. Group commit counters and durations are charged
once to the driving request. Sum counts over a run, including zero-count
waiters. Missing fields on older binaries are unknown. Timing phases overlap.
