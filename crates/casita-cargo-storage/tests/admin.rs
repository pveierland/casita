#![cfg(unix)]
use casita::{Cache, CacheKey, Repository};
use std::process::Command;

#[tokio::test]
async fn administration_is_scoped_bounded_and_dry_by_default() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("repo");
    let repo = Repository::local(&path).await.unwrap();
    let cache = Cache::open(repo.clone()).await.unwrap();
    for bytes in [b"a", b"b"] {
        cache
            .put(
                CacheKey::Object(blake3::hash(bytes).into()),
                1,
                &mut &bytes[..],
            )
            .await
            .unwrap();
    }
    let target = repo.roots().await.unwrap()[0].target().clone();
    let name = casita::RootName::try_from("private").unwrap();
    repo.set_root(name.clone(), target.clone()).await.unwrap();
    drop(cache);
    drop(repo);
    let run = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"))
            .arg("--repository")
            .arg(&path)
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{:?}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(!String::from_utf8_lossy(&result.stdout).contains("private"));
        serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap()
    };
    assert_eq!(run(&["health"])["shared_bytes"], 1);
    assert_eq!(run(&["evict", "--max-bytes", "0"])["selected"], 2);
    assert_eq!(run(&["health"])["entries"], 2);
    assert_eq!(
        run(&["evict", "--max-bytes", "0", "--limit", "1", "--apply"])["removed"],
        1
    );
    assert_eq!(run(&["collect"])["dry_run"], true);
    assert_eq!(run(&["collect", "--apply"])["dry_run"], false);
    assert_eq!(run(&["health"])["entries"], 1);
    assert_eq!(
        Repository::local(&path)
            .await
            .unwrap()
            .root(&name)
            .await
            .unwrap(),
        Some(target)
    );
}

#[test]
fn dry_run_does_not_initialize_an_unknown_directory() {
    let dir = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"))
        .arg("--repository")
        .arg(dir.path())
        .args(["evict", "--max-bytes", "0"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
