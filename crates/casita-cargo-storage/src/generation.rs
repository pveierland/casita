#[test]
#[ignore = "requires protoc"]
fn generated_bindings() {
    let dir = tempfile::tempdir().unwrap();
    prost_build::Config::new()
        .out_dir(dir.path())
        .compile_protos(&["storage.proto"], &["."])
        .unwrap();
    let generated = std::fs::read_to_string(dir.path().join("cargo.storage.v1.rs")).unwrap();
    if std::env::var_os("UPDATE_BINDINGS").is_some() {
        std::fs::write("src/wire.rs", generated).unwrap();
    } else {
        assert_eq!(generated, std::fs::read_to_string("src/wire.rs").unwrap());
    }
}
