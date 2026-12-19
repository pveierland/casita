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
