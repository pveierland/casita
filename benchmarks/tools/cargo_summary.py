"""Compare archived producer, consumer and no-op samples without a compiler."""
import argparse
import gzip
import json
from pathlib import Path


def project_table(samples):
    identities = {(s["source"], s["lock"], s["cargo"], s["jobs"]) for s in samples}
    if len(identities) != 1:
        raise ValueError("project, lockfile, client or parallelism changed")
    baseline = next(s for s in samples if s["mode"] == "off")["phases"][1]["rustc"]
    print("| Provider | Producer | Consumer | Avoided | Hits | Misses | Warm |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for sample in sorted(samples, key=lambda s: s["mode"]):
        producer, consumer, warm = sample["phases"]
        if warm["rustc"]:
            raise ValueError("warm build invoked rustc")
        print(f'| {sample["mode"]} | {producer["rustc"]} | {consumer["rustc"]} '
              f'| {baseline - consumer["rustc"]} | {consumer["compiler_hits"]} '
              f'| {consumer["compiler_misses"]} | {warm["rustc"]} |')


def pressure_table(samples):
    print("| Libraries | Stored indexes | Pending | Consumer compiles | Avoided | Warm compiles |")
    print("|---:|---:|---:|---:|---:|---:|")
    for sample in samples:
        producer, consumer, warm = sample["samples"][0]["rows"]
        published = {call["key"] for call in producer["calls"]
                     if call["method"] == "PutIf" and call["outcome"] == "STATUS_STORED"}
        count = sample["options"]["libraries"]
        if warm["commands"] or producer["libraries"] != count:
            raise ValueError("unexpected command counts")
        print(f'| {count} | {len(published)} | {producer["pending"]} | {consumer["libraries"]} '
              f'| {count - consumer["libraries"]} | {warm["libraries"]} |')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("samples", type=Path, nargs="+")
    args = parser.parse_args()
    if len(args.samples) == 1 and args.samples[0].suffix == ".gz":
        with gzip.open(args.samples[0], "rt") as handle:
            pressure_table(json.load(handle))
    else:
        project_table([json.loads(path.read_text()) for path in args.samples])


if __name__ == "__main__":
    main()
