//! Marker files for Responses background responses that outlive their process.
//!
//! While a thread waits on a background response, `CODEX_HOME/background-responses/<thread_id>.json`
//! names the response so another process can find the thread and collect it. The thread's rollout
//! holds the same record; the marker only makes such threads discoverable without reading rollouts.
//!
//! The process polling a response holds an exclusive lock on `<thread_id>.lock`. The lock ends
//! with the process, so a marker nobody has claimed belongs to a process that exited.

use codex_protocol::background::BackgroundWindow;
use serde::Deserialize;
use serde::Serialize;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

const DIR: &str = "background-responses";

/// A background response a thread is waiting on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundMarker {
    pub thread_id: String,
    pub turn_id: String,
    pub response_id: String,
    pub window: BackgroundWindow,
    /// Unix timestamp (in milliseconds) when the response was submitted.
    pub submitted_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout_path: Option<PathBuf>,
}

pub fn marker_dir(codex_home: &Path) -> PathBuf {
    codex_home.join(DIR)
}

fn marker_path(codex_home: &Path, thread_id: &str) -> PathBuf {
    marker_dir(codex_home).join(format!("{thread_id}.json"))
}

fn lock_path(codex_home: &Path, thread_id: &str) -> PathBuf {
    marker_dir(codex_home).join(format!("{thread_id}.lock"))
}

/// Held by the process that polls a thread's pending response.
#[derive(Debug)]
pub struct MarkerClaim(#[allow(dead_code)] std::fs::File);

/// Claims the thread's pending response, or returns `None` while another process holds it.
///
/// Blocks briefly before giving up, because a scan for unclaimed markers takes the same lock
/// for a moment and must not look like an owner.
pub fn claim(codex_home: &Path, thread_id: &str) -> io::Result<Option<MarkerClaim>> {
    for _ in 0..5 {
        if let Some(claim) = try_claim(codex_home, thread_id)? {
            return Ok(Some(claim));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    try_claim(codex_home, thread_id)
}

fn try_claim(codex_home: &Path, thread_id: &str) -> io::Result<Option<MarkerClaim>> {
    std::fs::create_dir_all(marker_dir(codex_home))?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock_path(codex_home, thread_id))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(MarkerClaim(file))),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(err)) => Err(err),
    }
}

/// Markers whose owning process has exited.
pub fn unclaimed_markers(codex_home: &Path) -> Vec<BackgroundMarker> {
    let Ok(entries) = std::fs::read_dir(marker_dir(codex_home)) else {
        return Vec::new();
    };
    let mut markers: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .filter_map(|path| read_marker(&path).ok())
        .filter(|marker| matches!(try_claim(codex_home, &marker.thread_id), Ok(Some(_))))
        .collect();
    markers.sort_by_key(|marker| marker.submitted_at);
    markers
}

/// Removes the thread's marker unless another process still owns it.
pub fn remove_unclaimed_marker(codex_home: &Path, thread_id: &str) -> io::Result<()> {
    if !marker_path(codex_home, thread_id).exists() {
        return Ok(());
    }
    match claim(codex_home, thread_id)? {
        Some(_claim) => remove_files(codex_home, thread_id),
        None => Ok(()),
    }
}

fn remove_files(codex_home: &Path, thread_id: &str) -> io::Result<()> {
    for path in [
        marker_path(codex_home, thread_id),
        lock_path(codex_home, thread_id),
    ] {
        match std::fs::remove_file(path) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
            _ => {}
        }
    }
    Ok(())
}

/// Replaces the thread's marker atomically.
pub fn write_marker(codex_home: &Path, marker: &BackgroundMarker) -> io::Result<()> {
    let dir = marker_dir(codex_home);
    std::fs::create_dir_all(&dir)?;
    let path = marker_path(codex_home, &marker.thread_id);
    let temp = dir.join(format!(".{}.{}.tmp", marker.thread_id, std::process::id()));
    std::fs::write(&temp, serde_json::to_vec_pretty(marker)?)?;
    std::fs::rename(&temp, &path).inspect_err(|_| {
        let _ = std::fs::remove_file(&temp);
    })
}

/// Removes the thread's marker if it still names `response_id`.
pub fn remove_marker(codex_home: &Path, thread_id: &str, response_id: &str) -> io::Result<()> {
    match read_marker(&marker_path(codex_home, thread_id)) {
        Ok(marker) if marker.response_id != response_id => Ok(()),
        Ok(_) | Err(_) => remove_files(codex_home, thread_id),
    }
}

pub fn read_marker(path: &Path) -> io::Result<BackgroundMarker> {
    let bytes = std::fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    fn marker(response_id: &str) -> BackgroundMarker {
        BackgroundMarker {
            thread_id: "thread-1".into(),
            turn_id: "turn-1".into(),
            response_id: response_id.into(),
            window: BackgroundWindow::TwoHours,
            submitted_at: 1_000,
            rollout_path: None,
        }
    }

    #[test]
    fn marker_is_replaced_and_removed_only_for_its_response() {
        let home = tempfile::tempdir().expect("tempdir");
        let path = marker_path(home.path(), "thread-1");

        write_marker(home.path(), &marker("resp_1")).expect("write");
        write_marker(home.path(), &marker("resp_2")).expect("replace");
        remove_marker(home.path(), "thread-1", "resp_1").expect("keep newer");

        assert_eq!(read_marker(&path).expect("read"), marker("resp_2"));
        remove_marker(home.path(), "thread-1", "resp_2").expect("remove");
        assert!(!path.exists());
        assert_eq!(
            std::fs::read_dir(marker_dir(home.path()))
                .expect("dir")
                .count(),
            0
        );
    }

    #[test]
    fn claim_outlasts_a_concurrent_scan() {
        let home = tempfile::tempdir().expect("tempdir");
        let scan = try_claim(home.path(), "thread-1")
            .expect("scan")
            .expect("unclaimed");
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            drop(scan);
        });

        assert!(matches!(claim(home.path(), "thread-1"), Ok(Some(_))));
        release.join().expect("release");
    }

    #[test]
    fn scan_skips_markers_a_live_process_claims() {
        let home = tempfile::tempdir().expect("tempdir");
        let owned = BackgroundMarker {
            thread_id: "thread-owned".into(),
            ..marker("resp_owned")
        };
        let orphaned = BackgroundMarker {
            thread_id: "thread-orphaned".into(),
            submitted_at: 2_000,
            ..marker("resp_orphaned")
        };
        write_marker(home.path(), &owned).expect("write owned");
        write_marker(home.path(), &orphaned).expect("write orphaned");
        write_marker(home.path(), &marker("resp_1")).expect("write");
        std::fs::write(marker_dir(home.path()).join("garbage.json"), "{").expect("garbage");
        let claim = claim(home.path(), "thread-owned")
            .expect("claim")
            .expect("unclaimed");

        assert_eq!(
            unclaimed_markers(home.path()),
            vec![marker("resp_1"), orphaned]
        );
        remove_unclaimed_marker(home.path(), "thread-owned").expect("skip owned");
        assert!(marker_path(home.path(), "thread-owned").exists());
        assert!(matches!(
            super::claim(home.path(), "thread-owned"),
            Ok(None)
        ));

        drop(claim);
        assert_eq!(unclaimed_markers(home.path()).len(), 3);
        remove_unclaimed_marker(home.path(), "thread-owned").expect("remove orphan");
        assert!(!marker_path(home.path(), "thread-owned").exists());
    }
}
