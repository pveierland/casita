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
