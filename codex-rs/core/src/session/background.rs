//! Per-thread state for Responses background completion windows.
//!
//! A thread's continuation ID is recorded in its rollout under a reserved
//! world-state key the first time it sends a background request. Resumed
//! threads and forks that copy the rollout keep the ID, so their follow-ups
//! keep queue priority. The record never enters the model-visible baseline.

use super::Session;
use super::step_settings::ResolvedStepSettings;
use super::step_settings::StepSettings;
use super::turn_context::TurnContext;
use codex_api::BackgroundObserver;
use codex_api::BackgroundRequest;
use codex_api::PendingResponse;
use codex_history::RolloutItem;
use codex_protocol::background::BackgroundResponseUpdatedEvent;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::WorldStateItem;
use serde::Deserialize;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;
use tokio_util::sync::CancellationToken;

const KEY: &str = "codex_background";

#[derive(Deserialize)]
struct Continuation {
    continuation_id: String,
}

#[derive(Default)]
struct ThreadBackground {
    continuation: OnceLock<Continuation>,
    /// Cancelled when the thread should leave its pending responses running
    /// rather than cancel them as an interrupt does.
    detach: CancellationToken,
}

/// Whether the thread's settings select a window. Such threads never use WebSockets.
pub(super) fn selected(settings: &StepSettings) -> bool {
    settings
        .service_tier
        .as_deref()
        .and_then(BackgroundWindow::from_service_tier)
        .is_some()
}

pub(super) fn is_record(state: &WorldStateItem) -> bool {
    state.state.contains_key(KEY)
}

/// Adopts the latest record from a resumed or forked rollout.
pub(super) fn restore(session: &Session, items: &[RolloutItem]) {
    let continuation = items
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::WorldState(state) => state.state.get(KEY),
            _ => None,
        })
        .and_then(|value| serde_json::from_value::<Continuation>(value.clone()).ok());
    session
        .services
        .session_extension_data
        .insert(ThreadBackground {
            continuation: continuation.map(OnceLock::from).unwrap_or_default(),
            detach: CancellationToken::new(),
        });
}

/// Background settings for a sampling request, or `None` without a window.
pub(super) async fn request(
    session: &Arc<Session>,
    turn_context: &Arc<TurnContext>,
    settings: &ResolvedStepSettings,
) -> Option<BackgroundRequest> {
    let window = settings.background?;
    let state = session
        .services
        .session_extension_data
        .get_or_init(ThreadBackground::default);
    let mut created = false;
    let continuation = state.continuation.get_or_init(|| {
        created = true;
        Continuation {
            continuation_id: session.thread_id.to_string(),
        }
    });
    if created {
        record(session, continuation).await;
    }
    Some(BackgroundRequest {
        window,
        continuation_id: continuation.continuation_id.clone(),
        detach: state.detach.clone(),
        observer: Some(observer(
            Arc::clone(session),
            Arc::clone(turn_context),
            /*first_request*/ created,
        )),
    })
}

/// Reports each state of a pending response as a turn event.
fn observer(
    session: Arc<Session>,
    turn_context: Arc<TurnContext>,
    first_request: bool,
) -> BackgroundObserver {
    Arc::new(move |pending: PendingResponse| {
        let session = Arc::clone(&session);
        let turn_context = Arc::clone(&turn_context);
        Box::pin(async move {
            let event = BackgroundResponseUpdatedEvent {
                response_id: pending.id,
                window: pending.window,
                submitted_at: unix_ms(pending.submitted_at),
                target_at: unix_ms(pending.submitted_at + pending.window.duration()),
                status: pending.status,
                first_request,
            };
            session
                .send_event(&turn_context, EventMsg::BackgroundResponseUpdated(event))
                .await;
        })
    })
}

fn unix_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
    })
}

async fn record(session: &Session, continuation: &Continuation) {
    let value = serde_json::json!({ "continuation_id": continuation.continuation_id });
    let patch = WorldStateItem::patch([(KEY.to_owned(), value)].into_iter().collect());
    session
        .persist_rollout_items(&[RolloutItem::WorldState(patch)])
        .await;
}
