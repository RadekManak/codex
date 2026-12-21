//! Keeps threads waiting on Responses background responses moving after their server exits.
//!
//! Such a thread leaves a marker that no live process claims once its server is gone (see
//! `codex_core::background_responses`). The managed daemon resumes those threads when it starts,
//! and keeps looking for more, since a killed server or closed terminal cannot hand them over.
//! Any other server hands them to the daemon as it exits, starting the daemon if needed.

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use codex_app_server_transport::daemon_recovery::RecoverySnapshot;
use codex_core::background_responses::unclaimed_markers;
use tracing::warn;

use crate::message_processor::MessageProcessor;

/// Exiting must not wait long on a daemon that does not answer.
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(10);

const SWEEP_INTERVAL: Duration = Duration::from_secs(10);

/// A response whose thread keeps failing to resume, for example because its rollout is gone,
/// waits for the next daemon start.
const MAX_SWEEP_ATTEMPTS: u32 = 5;

fn unclaimed_thread_ids(codex_home: &Path) -> Vec<String> {
    unclaimed_markers(codex_home)
        .into_iter()
        .map(|marker| marker.thread_id)
        .collect()
}

/// Adds threads whose background responses nobody collects to the daemon's startup restore.
pub(crate) fn add_unclaimed_threads(codex_home: &Path, snapshot: &mut RecoverySnapshot) {
    snapshot.loaded.extend(unclaimed_thread_ids(codex_home));
}

/// Resumes threads whose server died after this daemon started. Runs until aborted.
pub(crate) async fn sweep(codex_home: PathBuf, processor: Arc<MessageProcessor>) {
    let mut attempts = HashMap::<String, u32>::new();
    loop {
        tokio::time::sleep(SWEEP_INTERVAL).await;
        let home = codex_home.clone();
        let markers = match tokio::task::spawn_blocking(move || unclaimed_markers(&home)).await {
            Ok(markers) => markers,
            Err(err) => {
                warn!("failed to scan background response markers: {err}");
                continue;
            }
        };
        let loaded: Vec<_> = markers
            .into_iter()
            .filter(|marker| {
                let attempts = attempts.entry(marker.response_id.clone()).or_default();
                *attempts += 1;
                *attempts <= MAX_SWEEP_ATTEMPTS
            })
            .map(|marker| marker.thread_id)
            .collect();
        if !loaded.is_empty() {
            processor
                .restore_daemon_threads(RecoverySnapshot {
                    loaded: loaded.into_iter().collect(),
                    ..Default::default()
                })
                .await;
        }
    }
}

/// Asks the managed daemon to collect the background responses this server left running.
pub(crate) async fn hand_off(codex_home: PathBuf) {
    let thread_ids =
        match tokio::task::spawn_blocking(move || unclaimed_thread_ids(&codex_home)).await {
            Ok(thread_ids) if !thread_ids.is_empty() => thread_ids,
            Ok(_) => return,
            Err(err) => {
                warn!("failed to scan background response markers: {err}");
                return;
            }
        };
    match tokio::time::timeout(
        HANDOFF_TIMEOUT,
        codex_app_server_daemon::hand_off_background_threads(&thread_ids),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => warn!("failed to hand background responses to the daemon: {err:#}"),
        Err(_) => warn!("timed out handing background responses to the daemon"),
    }
}
