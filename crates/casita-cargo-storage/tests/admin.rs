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
    let identity = blake3::Hash::from_bytes(*cache.id()).to_hex().to_string();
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
    let status = run(&["status"]);
    assert_eq!(status["repository"], identity);
    assert_eq!(status["logical_bytes"], 2);
    assert_eq!(status["collection"]["pending_deletions"], 0);
    assert!(status.get("healthy").is_none());
    let health = run(&["health"]);
    assert_eq!(health["shared_bytes"], 1);
    assert_eq!(health["corrupt"], 0);
    assert_eq!(health["unchecked"], 0);
    assert_eq!(health["roots_checked"], 3);
    let recent = run(&["maintain", "--max-bytes", "0", "--apply"]);
    assert_eq!(recent["removed"], 0);
    assert_eq!(recent["over_budget_bytes"], 2);
    let planned = run(&[
        "maintain",
        "--max-bytes",
        "0",
        "--min-idle-secs",
        "0",
        "--limit",
        "1",
    ]);
    assert_eq!(planned["selected"], 1);
    assert_eq!(planned["remaining_bytes"], 2);
    assert_eq!(run(&["evict", "--max-bytes", "0"])["selected"], 2);
    assert_eq!(run(&["health"])["entries"], 2);
    assert_eq!(
        run(&["evict", "--max-bytes", "0", "--limit", "1", "--apply"])["removed"],
        1
    );
    assert_eq!(run(&["collect"])["dry_run"], true);
    assert_eq!(run(&["collect", "--apply"])["dry_run"], false);
    assert_eq!(run(&["health"])["entries"], 1);
    let args = [
        "maintain",
        "--max-bytes",
        "0",
        "--min-idle-secs",
        "0",
        "--limit",
        "1",
        "--apply",
    ];
    let applied = run(&args);
    assert_eq!(applied["collection"]["state"], "completed");
    assert_eq!(applied["removed"], 1);
    assert_eq!(applied["over_budget_bytes"], 0);
    assert_eq!(run(&args)["removed"], 0);
    assert_eq!(run(&["health"])["healthy"], true);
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

#[tokio::test]
async fn interrupted_retention_worker() {
    let Some(path) = std::env::var_os("CASITA_TEST_INTERRUPTED_RETENTION") else {
        return;
    };
    let repo = Repository::local(path).await.unwrap();
    let cache = Cache::open(repo.clone()).await.unwrap();
    for id in 0..3 {
        cache
            .put_if([id; 32], None, 1, &mut &b"v"[..])
            .await
            .unwrap();
        if id < 2 {
            // Simulate pressure eviction outside the cache. The root is
            // gone but the index version has not been cleaned up.
            let name = cache.root_name(CacheKey::Index([id; 32]));
            let target = repo.root(&name).await.unwrap().unwrap();
            assert!(repo.remove_root(&name, &target).await.unwrap());
        }
    }
    std::process::exit(71);
}

#[tokio::test]
async fn maintenance_recovers_orphan_versions_one_pass_at_a_time() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("repo");
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "interrupted_retention_worker"])
        .env("CASITA_TEST_INTERRUPTED_RETENTION", &path)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(71));

    for expected in [1, 1, 0] {
        let result = Command::new(env!("CARGO_BIN_EXE_casita-cargo-storage"))
            .arg("--repository")
            .arg(&path)
            .args(["maintain", "--max-bytes", "1", "--limit", "1", "--apply"])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["versions_removed"], expected);
        assert_eq!(report["remaining_bytes"], 1);
    }
    let repo = Repository::local(path).await.unwrap();
    let cache = Cache::existing(repo.clone()).await.unwrap().unwrap();
    assert!(
        cache
            .get(CacheKey::Index([2; 32]))
            .await
            .unwrap()
            .unwrap()
            .version
            .is_some()
    );
    assert!(repo.fsck().await.unwrap().is_healthy());
}
