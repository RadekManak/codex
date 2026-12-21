//! Marker files for Responses background responses that outlive their process.
//!
//! While a thread waits on a background response, `CODEX_HOME/background-responses/<thread_id>.json`
//! names the response so another process can find the thread and collect it. The thread's rollout
//! holds the same record; the marker only makes such threads discoverable without reading rollouts.

use codex_protocol::background::BackgroundWindow;
use serde::Deserialize;
use serde::Serialize;
use std::io;
use std::path::Path;
use std::path::PathBuf;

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
    let path = marker_path(codex_home, thread_id);
    match read_marker(&path) {
        Ok(marker) if marker.response_id != response_id => Ok(()),
        Ok(_) | Err(_) => match std::fs::remove_file(&path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        },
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
}
