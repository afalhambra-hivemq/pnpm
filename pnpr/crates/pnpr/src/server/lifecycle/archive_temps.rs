//! Sweeps of the archive staging files a process left behind.

use crate::{
    Config,
    server::{
        AppInner,
        Arc,
        Ecosystem,
    },
};
use pnpr_config::RoutingConfig;

/// Remove the archive staging files a process left behind when it stopped
/// between writing an archive and storing it, in every hosted namespace.
/// [`spawn_periodic_archive_temp_sweep`] repeats it while the server runs.
pub(super) async fn sweep_abandoned_archive_temps(config: &Config) -> pnpr_error::Result<()> {
    let bases = pnpr_storage::archive_temp_bases(
        &config.storage,
        &hosted_archive_namespaces(&config.routing),
    );
    let max_age = crate::cache_maintenance::archive_staging_max_age(config);
    sweep_archive_temp_bases(&bases, max_age).await
}

/// Sweep abandoned archive staging files periodically, in the hosted
/// namespaces of the graph the server serves at each pass.
pub(super) fn spawn_periodic_archive_temp_sweep(inner: &Arc<AppInner>) {
    let max_age = crate::cache_maintenance::archive_staging_max_age(&inner.config);
    let period =
        max_age.clamp(std::time::Duration::from_secs(30), std::time::Duration::from_mins(5));
    let inner = Arc::downgrade(inner);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.tick().await;
        loop {
            interval.tick().await;
            let Some(inner) = inner.upgrade() else { break };
            if let Err(err) = sweep_current_archive_temps(&inner).await {
                tracing::warn!(error = %err, "sweeping abandoned archive staging files failed");
            }
        }
    });
}

/// One periodic pass of [`spawn_periodic_archive_temp_sweep`].
pub(super) async fn sweep_current_archive_temps(inner: &AppInner) -> pnpr_error::Result<()> {
    let routing = inner.current_routing();
    let namespaces = hosted_archive_namespaces(&routing);
    let bases = pnpr_storage::archive_temp_bases(&inner.config.storage, &namespaces);
    let max_age = crate::cache_maintenance::archive_staging_max_age(&inner.config);
    sweep_archive_temp_bases(&bases, max_age).await
}

fn hosted_archive_namespaces(routing: &RoutingConfig) -> Vec<(String, Ecosystem)> {
    let mut namespaces: Vec<(String, Ecosystem)> = routing.hosted
        .iter()
        .filter_map(|(name, hosted)| {
            Some((hosted.namespace.clone(), routing.registries.ecosystem(name)?))
        })
        .collect();
    namespaces.sort_unstable();
    namespaces.dedup();
    namespaces
}

async fn sweep_archive_temp_bases(
    bases: &[std::path::PathBuf],
    max_age: std::time::Duration,
) -> pnpr_error::Result<()> {
    for base in bases {
        let swept = pnpr_storage::sweep_stale_temps(base, max_age).await?;
        if swept.files > 0 {
            tracing::info!(
                swept = swept.files,
                bytes = swept.bytes,
                "removed abandoned archive staging files",
            );
        }
    }
    Ok(())
}
