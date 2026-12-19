# Cargo worktree qualification

Use the [runner commands](../../cargo-worktrees.md#locked-projects-and-source-recovery)
with the following snapshots. The runner records SHA-256 hashes of the
sources, lockfile and executables in each sample.

| Project | Source | Lockfile |
|---|---|---|
| Cargo | `a5ddc8b607fb` | committed Cargo.lock |
| Casita service | `ce9e6db0` before import reordering | `service.Cargo.lock` resolved locally |
| pulldown-cmark | crates.io 0.13.6 | `pulldown-cmark.Cargo.lock` with unicode-width 0.2.2 |

The [directory comparison](pulldown-directory.json) compiled nine units
from a clean checkout, with six cache misses. The consumer compiled three
units, recorded six hits and no misses, and produced the expected HTML.
The warm build compiled zero units. One sample with concurrent host activity
establishes functionality only. It cannot establish a speedup.

The [source recovery sample](sources.json) loaded one archive snapshot
after removing the seed home and disabling the archive origin. A final
locked offline build used no service requests and executed the expected
code. This checks retrieval independently of build artifact restoration.

## Matched provider controls

The [six raw samples](pulldown/) use the same pulldown-cmark source,
client and three jobs. The client was built from revision `19ecf32093c9`.
The compiler was rustc 1.102.0-nightly (`a27f10be2`). For each provider
run the project command above with `--jobs 3`, the corresponding `--mode`
and an instrumented `--service` for persistent or launched. Each row
is one run with other builds active. Use compiler command counts for comparison. Avoid conclusions from
elapsed time. Hits and misses count decisions reported by the client.
They omit ineligible or cancelled work. Avoided commands use the consumer
with caching disabled as the baseline. Every binary passed its HTML check.

| Provider | Producer | Consumer | Avoided | Hits | Misses | Warm |
|---|---:|---:|---:|---:|---:|---:|
| directory | 9 | 4 | 5 | 5 | 1 | 0 |
| launched | 9 | 8 | 1 | 1 | 4 | 0 |
| local | 9 | 9 | 0 | 0 | 6 | 0 |
| off | 9 | 9 | 0 | 0 | 0 | 0 |
| persistent | 9 | 7 | 2 | 2 | 4 | 0 |
| unavailable | 9 | 9 | 0 | 0 | 5 | 0 |

## Publication pressure

These [compressed raw samples](pressure.json.gz) used Cargo `a5ddc8b607fb`
and the optimized instrumented service. They preserve counters and timings
with local executable and output paths omitted. Each case discarded the
producer after a single build, including its pending work. The producer
reported a flush timeout at about 500 ms in each run. Stored counts distinct
successful index publications received by the service. Pending counts
intents left in the producer home. The relative contributions of repository
latency, client limits and other host activity require controlled runs.

| Libraries | Stored indexes | Pending | Consumer compiles | Avoided | Warm compiles |
|---:|---:|---:|---:|---:|---:|
| 31 | 6 | 25 | 27 | 4 | 0 |
| 32 | 5 | 27 | 28 | 4 | 0 |
| 33 | 7 | 26 | 32 | 1 | 0 |
| 272 | 35 | 237 | 270 | 2 | 0 |

```sh
for count in 31 32 33 272; do
  python3 -m benchmarks.cli run cargo-worktrees --cargo "$CLIENT" --service "$SERVER" \
    --providers persistent --trim --metrics --jobs 4 --payload 0 \
    --libraries "$count" --output "pressure-$count.json"
done
report=benchmarks/reports/cargo-worktrees
python3 benchmarks/tools/cargo_summary.py "$report"/pulldown/*.json
python3 benchmarks/tools/cargo_summary.py "$report"/pressure.json.gz
```

The [optimized source probe](sources-optimized.json) repeated the separate
archive-recovery check with the same client and server hashes as the pressure
runs. For verification, the workload lockfile SHA-256 values are

```text
53a198014f0828e28384bbac71a8169260a4211169ae07ffcfc2a4cc35f45d4f  cargo/Cargo.lock
e1791f7cf520cd2c002936a47e20063303f9ecb4e2c0b3bf19cfb435a46a7201  service.Cargo.lock
48440de0c6e7cc2647397d88341cf465dade6b07de4d793227cd849af2dc8649  pulldown-cmark.Cargo.lock
```

## Repository builds

The following controls use three jobs per build and the same client and
service binaries as the matched external measurements above. Each project
uses its own fixed source snapshot and lockfile across all six modes.
The Cargo build used the nightly compiler above. The service build used
rustc 1.99.1 for compatibility with its pinned dependencies. Each mode had
its own producer, consumer and service repository. The second checkout had
independent private outputs and a clean Cargo home. Pending uploads in a
discarded producer cannot benefit its consumer.

Each run checked the linked library argument, then used the built Cargo
executable to read the workspace metadata or launched the built service
and checked its socket. A variant can compile successfully after a cache
miss or timeout. The counts below distinguish that path from a compiler
hit. The raw files include child CPU, elapsed time, disk usage, service
counters, remaining uploads and executable hashes for each phase. These
are individual runs on a busy host. Use the counts to assess coverage.
Repeat on a quiet host before drawing timing conclusions.

### [Cargo](cargo/)

| Provider | Producer | Consumer | Avoided | Hits | Misses | Warm |
|---|---:|---:|---:|---:|---:|---:|
| directory | 342 | 336 | 6 | 6 | 125 | 0 |
| launched | 342 | 340 | 2 | 2 | 128 | 0 |
| local | 342 | 342 | 0 | 0 | 130 | 0 |
| off | 342 | 342 | 0 | 0 | 0 | 0 |
| persistent | 342 | 341 | 1 | 1 | 131 | 0 |
| unavailable | 342 | 342 | 0 | 0 | 132 | 0 |

### [Casita service](service/)

| Provider | Producer | Consumer | Avoided | Hits | Misses | Warm |
|---|---:|---:|---:|---:|---:|---:|
| directory | 385 | 355 | 30 | 30 | 112 | 0 |
| launched | 385 | 385 | 0 | 0 | 142 | 0 |
| local | 385 | 385 | 0 | 0 | 143 | 0 |
| off | 385 | 385 | 0 | 0 | 0 | 0 |
| persistent | 385 | 385 | 0 | 0 | 144 | 0 |
| unavailable | 385 | 385 | 0 | 0 | 142 | 0 |

### [External project with the updated client](pulldown-current/)

An additional six runs used Cargo `c811a0d4eed5` and the service
built from this workspace. They used the same source, HTML check and three
jobs as the original external comparison. Service and client hashes are
recorded in the samples. Compare work within each table. Host load and
the client and server builds differ between the two sets of runs.

| Provider | Producer | Consumer | Avoided | Hits | Misses | Warm |
|---|---:|---:|---:|---:|---:|---:|
| directory | 9 | 2 | 7 | 7 | 1 | 0 |
| launched | 9 | 5 | 4 | 4 | 3 | 0 |
| local | 9 | 9 | 0 | 0 | 7 | 0 |
| off | 9 | 9 | 0 | 0 | 0 | 0 |
| persistent | 9 | 6 | 3 | 3 | 4 | 0 |
| unavailable | 9 | 9 | 0 | 0 | 7 | 0 |

```sh
report=benchmarks/reports/cargo-worktrees
python3 benchmarks/tools/cargo_summary.py "$report"/cargo/*.json
python3 benchmarks/tools/cargo_summary.py "$report"/service/*.json
python3 benchmarks/tools/cargo_summary.py "$report"/pulldown-current/*.json
```

## Large dependency graphs

The updated client and service also ran with five jobs and an empty
payload. Each build used a separate repository for its producer and
consumer pair. The producer was removed before the cold consumer ran.
The final warm builds ran no compiler commands. All three executions
checked the value of every library and the checkout path.

| Libraries | Committed indexes | Producer pending | Consumer compiled | Avoided | Pending after warm |
|---|---|---|---|---|---|
| 4095 | 478 | 3617 | 4038 | 57 | 3558 |
| 4096 | 483 | 3613 | 4030 | 66 | 3445 |
| 4097 | 506 | 3591 | 4023 | 74 | 3383 |

These graphs span the client's 4,096-key limit. A concurrent writer
can drain its backlog before the pending queue fills. A reader can run
out of time before processing all keys. The three samples show limited
recovery under load and do not isolate either effect.

```sh
python3 benchmarks/suites/cargo_matrix.py --cargo "$CLIENT" --service "$SERVER" \
  --jobs 5 --groups large --output large
```
