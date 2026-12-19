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
