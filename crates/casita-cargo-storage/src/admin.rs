//! Operator commands. No administrative method is exposed over IPC.
use casita::{Cache, CacheOccupancy, ErrorKind, IntegrityDisposition, Repository};
use clap::Subcommand;
use serde_json::json;
use std::{num::NonZeroUsize, time::Duration};

#[derive(Subcommand)]
pub(super) enum Admin {
    /// Show cache identity, logical occupancy and collection state without auditing payloads.
    Status,
    /// Preview a retention pass. Apply also prunes abandoned versions and tries repository-wide collection.
    Maintain {
        /// Target logical bytes including aliases.
        #[arg(long)]
        max_bytes: u64,
        /// Maximum cache roots and maximum orphan version deletes, each per pass.
        #[arg(long, default_value = "128")]
        limit: NonZeroUsize,
        /// Keep recently used entries. Access times are coalesced for one minute.
        #[arg(long, default_value_t = 3600)]
        min_idle_secs: u64,
        /// Apply checked removals and attempt one nonblocking collection.
        #[arg(long)]
        apply: bool,
    },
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
    pub(super) async fn run(self, repo: &Repository) -> Result<(), Box<dyn std::error::Error>> {
        let cache = Cache::existing(repo.clone())
            .await?
            .ok_or("repository has no cache")?;
        let identity = blake3::Hash::from_bytes(*cache.id()).to_hex().to_string();
        let mut report = match self {
            Self::Status => {
                let state = repo.collection_status().await?;
                let mut report = occupancy(cache.occupancy().await?);
                report["collection"] = json!({
                    "active_pins": state.active_pins,
                    "collector_present": state.collector_present,
                    "prune_pending": state.prune_pending,
                    "pending_deletions": state.pending_deletions,
                });
                report
            }
            Self::Maintain {
                max_bytes,
                limit,
                min_idle_secs,
                apply,
            } => {
                let limit = limit.get();
                let plan = cache
                    .plan_eviction_idle(max_bytes, limit, Duration::from_secs(min_idle_secs))
                    .await?;
                let mut report = json!({
                    "dry_run": !apply, "selected": plan.entries(), "selected_bytes": plan.bytes(),
                    "limit": limit, "max_bytes": max_bytes, "min_idle_secs": min_idle_secs,
                });
                if apply {
                    report["removed"] = json!(plan.apply().await?);
                    report["versions_removed"] = json!(cache.prune_versions_up_to(limit).await?);
                    report["collection"] = match repo.try_collect().await {
                        Ok(removed) => json!({
                            "state": "completed", "objects": removed.logical_objects,
                            "payloads": removed.payload_blobs, "chunks": removed.chunks,
                        }),
                        Err(error) if error.kind() == ErrorKind::Busy => {
                            json!({"state":"deferred"})
                        }
                        Err(error) => return Err(error.into()),
                    };
                }
                let remaining = cache.occupancy().await?.logical_bytes;
                report["remaining_bytes"] = json!(remaining);
                report["over_budget_bytes"] = json!(remaining.saturating_sub(max_bytes));
                report
            }
            Self::Health => {
                let integrity = repo.fsck().await?;
                let mut report = occupancy(cache.occupancy().await?);
                let count = |kind| {
                    integrity
                        .issues
                        .iter()
                        .filter(|issue| issue.disposition == kind)
                        .count()
                };
                report["repository"] = json!(identity);
                report["healthy"] = json!(integrity.is_healthy());
                report["issues"] = json!(integrity.issues.len());
                report["corrupt"] = json!(count(IntegrityDisposition::Corrupt));
                report["collectible"] = json!(count(IntegrityDisposition::Collectible));
                report["unchecked"] = json!(count(IntegrityDisposition::Unchecked));
                report["objects_checked"] = json!(integrity.objects_checked);
                report["roots_checked"] = json!(integrity.roots_checked);
                report["payloads_checked"] = json!(integrity.payloads_checked);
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
                // An interrupted local prune can fence metadata writes until
                // collection recovers it under the filesystem lock.
                let report = if apply {
                    repo.try_collect().await?
                } else {
                    repo.preview_collection().await?
                };
                let versions = if apply {
                    cache.prune_versions().await?
                } else {
                    0
                };
                json!({"dry_run":!apply,"versions_removed":versions,"objects":report.logical_objects,
                    "payloads":report.payload_blobs,"chunks":report.chunks})
            }
        };
        report["repository"] = json!(identity);
        println!("{report}");
        Ok(())
    }
}

fn occupancy(usage: CacheOccupancy) -> serde_json::Value {
    json!({
        "entries": usage.entries, "logical_bytes": usage.logical_bytes,
        "unique_bytes": usage.unique_bytes, "shared_bytes": usage.shared_bytes,
        "reclaimable_bytes": usage.reclaimable_bytes,
    })
}
