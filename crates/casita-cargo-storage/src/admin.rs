//! Local operator commands. No administrative method is exposed over IPC.
use casita::{Cache, Repository};
use clap::Subcommand;
use serde_json::json;
use std::path::Path;

#[derive(Subcommand)]
pub(super) enum Admin {
    /// Audit repository integrity and summarize logical cache occupancy.
    Health,
    /// Select oldest evictable cache entries. Dry run unless --apply is set.
    Evict {
        /// Desired logical bytes, including aliases.
        #[arg(long)]
        max_bytes: u64,
        /// Maximum roots removed in this pass.
        #[arg(long, default_value_t = 128)]
        limit: usize,
        /// Remove bindings which still match the observed version and policy.
        #[arg(long)]
        apply: bool,
    },
    /// Preview repository-wide collection. Apply only with --apply.
    Collect {
        #[arg(long)]
        apply: bool,
    },
}

impl Admin {
    pub(super) async fn run(self, path: &Path) -> Result<(), Box<dyn std::error::Error>> {
        if !path.is_absolute() || !path.join("casita.sqlite").is_file() {
            return Err("expected an existing absolute repository directory".into());
        }
        let repo = Repository::local(path).await?;
        let cache = Cache::existing(repo.clone())
            .await?
            .ok_or("repository has no cache")?;
        let report = match self {
            Self::Health => {
                let integrity = repo.fsck().await?;
                let usage = cache.occupancy().await?;
                let report = json!({
                    "healthy":integrity.is_healthy(), "issues":integrity.issues.len(),
                    "entries":usage.entries,"logical_bytes":usage.logical_bytes,
                    "unique_bytes":usage.unique_bytes,"shared_bytes":usage.shared_bytes,
                    "reclaimable_bytes":usage.reclaimable_bytes,
                });
                if !integrity.is_healthy() {
                    println!("{report}");
                    return Err("repository integrity check failed".into());
                }
                report
            }
            Self::Evict {
                max_bytes,
                limit,
                apply,
            } => {
                let plan = cache.plan_eviction(max_bytes, limit).await?;
                let selected = plan.entries();
                let bytes = plan.bytes();
                let removed = if apply { plan.apply().await? } else { 0 };
                json!({"dry_run":!apply,"selected":selected,"selected_bytes":bytes,"removed":removed,
                    "remaining_bytes":cache.occupancy().await?.logical_bytes})
            }
            Self::Collect { apply } => {
                let versions = if apply {
                    cache.prune_versions().await?
                } else {
                    0
                };
                let report = if apply {
                    repo.try_collect().await?
                } else {
                    repo.preview_collection().await?
                };
                json!({"dry_run":!apply,"versions_removed":versions,"objects":report.logical_objects,
                    "payloads":report.payload_blobs,"chunks":report.chunks})
            }
        };
        println!("{report}");
        Ok(())
    }
}
