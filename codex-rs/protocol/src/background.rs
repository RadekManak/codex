//! Responses API background completion windows.
//!
//! A thread selects a window through its `service_tier` setting with the
//! pseudo-values `background-2h` or `background-8h`. Requests for that thread
//! use the standard tier and let the API finish the response within the window.

use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use std::time::Duration;
use ts_rs::TS;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema, TS)]
pub enum BackgroundWindow {
    #[serde(rename = "2h")]
    TwoHours,
    #[serde(rename = "8h")]
    EightHours,
}

impl BackgroundWindow {
    pub fn from_service_tier(service_tier: &str) -> Option<Self> {
        match service_tier {
            "background-2h" => Some(Self::TwoHours),
            "background-8h" => Some(Self::EightHours),
            _ => None,
        }
    }

    /// The `service_tier` value that selects this window.
    pub const fn service_tier(self) -> &'static str {
        match self {
            Self::TwoHours => "background-2h",
            Self::EightHours => "background-8h",
        }
    }

    pub const fn duration(self) -> Duration {
        match self {
            Self::TwoHours => Duration::from_secs(2 * 60 * 60),
            Self::EightHours => Duration::from_secs(8 * 60 * 60),
        }
    }
}

/// Lifecycle status of a background response, as reported by the Responses API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundStatus {
    Queued,
    InProgress,
    Completed,
    Failed,
    Incomplete,
    Cancelled,
}

impl BackgroundStatus {
    pub const fn is_terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::InProgress)
    }
}

/// Progress of a background response the turn is waiting on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, TS)]
pub struct BackgroundResponseUpdatedEvent {
    pub response_id: String,
    pub window: BackgroundWindow,
    /// Unix timestamp (in milliseconds) when the request was submitted.
    pub submitted_at: i64,
    /// Unix timestamp (in milliseconds) when the completion window ends.
    pub target_at: i64,
    pub status: BackgroundStatus,
    /// Whether this is the first request under the thread's continuation ID.
    pub first_request: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn parses_only_background_pseudo_tiers() {
        assert_eq!(
            BackgroundWindow::from_service_tier("background-2h"),
            Some(BackgroundWindow::TwoHours)
        );
        assert_eq!(
            BackgroundWindow::from_service_tier("background-8h"),
            Some(BackgroundWindow::EightHours)
        );
        for window in [BackgroundWindow::TwoHours, BackgroundWindow::EightHours] {
            assert_eq!(
                BackgroundWindow::from_service_tier(window.service_tier()),
                Some(window)
            );
        }
        assert_eq!(BackgroundWindow::from_service_tier("priority"), None);
        assert_eq!(BackgroundWindow::from_service_tier("2h"), None);
        assert_eq!(
            serde_json::to_value(BackgroundWindow::EightHours).ok(),
            Some(serde_json::json!("8h"))
        );
    }
}
