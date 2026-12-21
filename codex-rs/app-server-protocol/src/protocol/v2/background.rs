use crate::JsonSchema;
use crate::TS;
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use serde::Deserialize;
use serde::Serialize;

/// Progress of a Responses background request the turn is waiting on.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct TurnBackgroundResponseUpdatedNotification {
    pub thread_id: String,
    pub turn_id: String,
    pub response_id: String,
    pub window: BackgroundWindow,
    /// Unix timestamp (in milliseconds) when the request was submitted.
    #[ts(type = "number")]
    pub submitted_at: i64,
    /// Unix timestamp (in milliseconds) when the completion window ends.
    #[ts(type = "number")]
    pub target_at: i64,
    pub status: BackgroundStatus,
    /// Whether this is the first request under the thread's continuation ID.
    pub first_request: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::common::ServerNotification;
    use crate::protocol::live_thread_projection::LiveThreadProjection;
    use crate::protocol::v2::Turn;
    use crate::protocol::v2::TurnItemsView;
    use crate::protocol::v2::TurnStartedNotification;
    use crate::protocol::v2::TurnStatus;
    use pretty_assertions::assert_eq;

    fn update(status: BackgroundStatus) -> TurnBackgroundResponseUpdatedNotification {
        TurnBackgroundResponseUpdatedNotification {
            thread_id: "thread".to_string(),
            turn_id: "turn".to_string(),
            response_id: "resp_1".to_string(),
            window: BackgroundWindow::TwoHours,
            submitted_at: 1_000,
            target_at: 7_201_000,
            status,
            first_request: true,
        }
    }

    #[test]
    fn live_projection_keeps_the_pending_response_for_late_joiners() {
        let mut projection = LiveThreadProjection::in_progress_items_only();
        projection.observe(&ServerNotification::TurnStarted(TurnStartedNotification {
            thread_id: "thread".to_string(),
            turn: Turn {
                id: "turn".to_string(),
                client_turn_id: None,
                root_turn_id: None,
                items: Vec::new(),
                items_view: TurnItemsView::NotLoaded,
                status: TurnStatus::InProgress,
                error: None,
                started_at: None,
                completed_at: None,
                duration_ms: None,
            },
        }));

        let queued = update(BackgroundStatus::Queued);
        projection.observe(&ServerNotification::TurnBackgroundResponseUpdated(
            queued.clone(),
        ));
        assert_eq!(projection.pending_background_response(), Some(&queued));

        projection.observe(&ServerNotification::TurnBackgroundResponseUpdated(update(
            BackgroundStatus::Completed,
        )));
        assert_eq!(projection.pending_background_response(), None);
    }
}
