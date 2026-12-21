//! Per-thread state for Responses background completion windows.
//!
//! The thread's background record lives in its rollout under a reserved world-state key that
//! never enters the model-visible baseline. It holds the continuation ID, whether a response
//! under that ID has completed, and the response the thread is waiting on. Resumed threads and
//! forks that copy the rollout keep the continuation ID, so their follow-ups keep queue priority.
//!
//! A pending response is also named by a marker file (see [`crate::background_responses`]).
//! An interrupt cancels it and clears both. Shutdown leaves it running, keeps both, and stops
//! the turn without a terminal event, so the next process that loads the thread recovers the
//! turn under its original ID and polls the stored response instead of submitting again.
//! The process polling a response claims its marker, so two processes never poll the same one.

use super::Session;
use super::step_settings::ResolvedStepSettings;
use super::step_settings::StepSettings;
use super::turn_context::TurnContext;
use crate::background_responses::BackgroundMarker;
use crate::background_responses::MarkerClaim;
use codex_api::BackgroundObserver;
use codex_api::BackgroundRequest;
use codex_api::BackgroundUpdate;
use codex_api::PendingResponse;
use codex_history::RolloutItem;
use codex_protocol::background::BackgroundResponseUpdatedEvent;
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ThreadSettingsOverrides;
use codex_protocol::protocol::WorldStateItem;
use codex_protocol::turn_input::SuspendTurnOutcome;
use serde::Deserialize;
use serde::Serialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;
use tokio_util::sync::CancellationToken;

const KEY: &str = "codex_background";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    continuation_id: String,
    /// A response under the continuation ID has finished. The first one waits longest.
    #[serde(default)]
    completed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<Pending>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Pending {
    thread_id: String,
    turn_id: String,
    response_id: String,
    window: BackgroundWindow,
    /// Unix timestamp (in milliseconds).
    submitted_at: i64,
}

impl Pending {
    fn response(&self) -> PendingResponse {
        PendingResponse {
            id: self.response_id.clone(),
            window: self.window,
            submitted_at: UNIX_EPOCH
                + Duration::from_millis(u64::try_from(self.submitted_at).unwrap_or(0)),
            status: BackgroundStatus::Queued,
        }
    }
}

#[derive(Default)]
struct ThreadBackground {
    record: tokio::sync::Mutex<Option<Record>>,
    /// The pending response of this thread's unfinished turn, found in its rollout.
    /// The turn's recovery polls it instead of submitting again.
    reattach: std::sync::Mutex<Option<Pending>>,
    /// Cancelled when the thread should leave its pending responses running
    /// rather than cancel them as an interrupt does.
    detach: CancellationToken,
    /// Held while this process polls the thread's pending response.
    claim: std::sync::Mutex<Option<MarkerClaim>>,
}

fn state(session: &Session) -> Arc<ThreadBackground> {
    session
        .services
        .session_extension_data
        .get_or_init(ThreadBackground::default)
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
    let mut record = items
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::WorldState(state) => state.state.get(KEY),
            _ => None,
        })
        .and_then(|value| serde_json::from_value::<Record>(value.clone()).ok());
    let thread_id = session.thread_id.to_string();
    // A fork copies the parent's record, but the parent still owns its response.
    let pending = record
        .as_mut()
        .and_then(|record| record.pending.take())
        .filter(|pending| pending.thread_id == thread_id);
    if let Some(record) = &mut record {
        record.pending = pending.clone();
    }
    let reattach = pending.filter(|pending| unfinished(items, &pending.turn_id));
    session
        .services
        .session_extension_data
        .insert(ThreadBackground {
            record: tokio::sync::Mutex::new(record),
            reattach: std::sync::Mutex::new(reattach),
            detach: CancellationToken::new(),
            claim: std::sync::Mutex::new(None),
        });
}

/// Whether the rollout's latest turn is `turn_id` and it has not ended.
fn unfinished(items: &[RolloutItem], turn_id: &str) -> bool {
    for item in items.iter().rev() {
        match item.event_msg() {
            Some(EventMsg::TurnStarted(event)) => return event.turn_id == turn_id,
            Some(EventMsg::TurnComplete(_) | EventMsg::TurnAborted(_)) => return false,
            _ => {}
        }
    }
    false
}

/// Recovers the turn whose background response outlived the previous process.
pub(super) async fn reattach(session: &Arc<Session>) {
    let state = state(session);
    let reattach = state
        .reattach
        .lock()
        .ok()
        .and_then(|pending| pending.clone());
    let recorded = state
        .record
        .lock()
        .await
        .as_ref()
        .is_some_and(|record| record.pending.is_some());
    if reattach.is_none() && !recorded {
        return;
    }
    let config = session.get_config().await;
    let codex_home = config.codex_home.to_path_buf();
    let thread_id = session.thread_id.to_string();
    let Some(Pending { turn_id, .. }) = reattach else {
        // The turn ended without its marker being removed.
        blocking(move || {
            crate::background_responses::remove_unclaimed_marker(&codex_home, &thread_id)
        })
        .await;
        return;
    };
    if !config.ephemeral && !take_claim(&state, codex_home, thread_id).await {
        tracing::info!("another process is collecting this thread's background response");
        if let Ok(mut pending) = state.reattach.lock() {
            pending.take();
        }
        return;
    }
    let options = session.recovered_turn_start_options(&turn_id).await;
    if let Err(error) = super::turn_input::handle_recovery(
        session,
        ThreadSettingsOverrides::default(),
        options,
        turn_id,
    )
    .await
    {
        tracing::warn!(%error, "could not reattach background response");
    }
}

/// Background settings for a sampling request, or `None` without a window.
#[expect(
    clippy::await_holding_invalid_type,
    reason = "the record lock serializes record changes with their rollout writes"
)]
pub(super) async fn request(
    session: &Arc<Session>,
    turn_context: &Arc<TurnContext>,
    settings: &ResolvedStepSettings,
) -> Option<BackgroundRequest> {
    let state = state(session);
    let existing = state.reattach.lock().ok().and_then(|mut pending| {
        pending
            .take_if(|pending| pending.turn_id == turn_context.sub_id)
            .map(|pending| pending.response())
    });
    // A recovered response keeps its window even if the thread's tier changed since.
    let window = existing
        .as_ref()
        .map(|pending| pending.window)
        .or(settings.background)?;
    let (continuation_id, first_request) = {
        let mut record = state.record.lock().await;
        if record.is_none() {
            let created = record.insert(Record {
                continuation_id: session.thread_id.to_string(),
                completed: false,
                pending: None,
            });
            persist(session, created).await;
        }
        let record = record.as_ref()?;
        (record.continuation_id.clone(), !record.completed)
    };
    Some(BackgroundRequest {
        window,
        continuation_id,
        detach: state.detach.clone(),
        observer: Some(observer(
            Arc::clone(session),
            Arc::clone(turn_context),
            state,
            first_request,
        )),
        existing,
    })
}

/// Records each state of a pending response and reports it as a turn event.
fn observer(
    session: Arc<Session>,
    turn_context: Arc<TurnContext>,
    state: Arc<ThreadBackground>,
    first_request: bool,
) -> BackgroundObserver {
    Arc::new(move |update: BackgroundUpdate| {
        let session = Arc::clone(&session);
        let turn_context = Arc::clone(&turn_context);
        let state = Arc::clone(&state);
        Box::pin(async move {
            match update {
                BackgroundUpdate::Status(pending) => {
                    track(&session, &turn_context, &state, &pending).await;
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
                }
                BackgroundUpdate::Released { id } => {
                    release(&session, &turn_context, &state, &id).await;
                }
            }
        })
    })
}

#[expect(
    clippy::await_holding_invalid_type,
    reason = "the record lock serializes record changes with their rollout writes"
)]
async fn track(
    session: &Session,
    turn_context: &TurnContext,
    state: &ThreadBackground,
    response: &PendingResponse,
) {
    let mut guard = state.record.lock().await;
    let Some(record) = guard.as_mut() else {
        return;
    };
    let finished = matches!(
        response.status,
        BackgroundStatus::Completed | BackgroundStatus::Incomplete
    );
    let submitted = !response.status.is_terminal()
        && record
            .pending
            .as_ref()
            .is_none_or(|pending| pending.response_id != response.id);
    if !submitted {
        if finished && !record.completed {
            record.completed = true;
            persist(session, record).await;
        }
        return;
    }
    let pending = Pending {
        thread_id: session.thread_id.to_string(),
        turn_id: turn_context.sub_id.clone(),
        response_id: response.id.clone(),
        window: response.window,
        submitted_at: unix_ms(response.submitted_at),
    };
    record.pending = Some(pending.clone());
    if !persist(session, record).await || turn_context.config.ephemeral {
        return;
    }
    let codex_home = turn_context.config.codex_home.to_path_buf();
    if !take_claim(state, codex_home.clone(), pending.thread_id.clone()).await {
        tracing::warn!("another process claims this thread's background response marker");
        return;
    }
    let marker = BackgroundMarker {
        thread_id: pending.thread_id,
        turn_id: pending.turn_id,
        response_id: pending.response_id,
        window: pending.window,
        submitted_at: pending.submitted_at,
        rollout_path: session.current_rollout_path().await.ok().flatten(),
    };
    blocking(move || crate::background_responses::write_marker(&codex_home, &marker)).await;
}

#[expect(
    clippy::await_holding_invalid_type,
    reason = "the record lock serializes record changes with their rollout writes"
)]
async fn release(
    session: &Session,
    turn_context: &TurnContext,
    state: &ThreadBackground,
    response_id: &str,
) {
    let mut guard = state.record.lock().await;
    let Some(record) = guard.as_mut() else {
        return;
    };
    if record
        .pending
        .take_if(|pending| pending.response_id == response_id)
        .is_none()
    {
        return;
    }
    persist(session, record).await;
    let codex_home = turn_context.config.codex_home.to_path_buf();
    let thread_id = session.thread_id.to_string();
    let response_id = response_id.to_owned();
    blocking(move || {
        crate::background_responses::remove_marker(&codex_home, &thread_id, &response_id)
    })
    .await;
    drop_claim(state);
}

/// Claims the thread's marker unless this process already holds it.
/// Returns false while another process holds it.
async fn take_claim(state: &ThreadBackground, codex_home: PathBuf, thread_id: String) -> bool {
    if state.claim.lock().is_ok_and(|claim| claim.is_some()) {
        return true;
    }
    let claimed = tokio::task::spawn_blocking(move || {
        crate::background_responses::claim(&codex_home, &thread_id)
    })
    .await;
    match claimed {
        Ok(Ok(Some(claim))) => {
            if let Ok(mut held) = state.claim.lock() {
                *held = Some(claim);
            }
            true
        }
        Ok(Ok(None)) => false,
        // Without a working lock, polling is still better than abandoning the response.
        Ok(Err(err)) => {
            tracing::warn!("failed to claim background response marker: {err}");
            true
        }
        Err(err) => {
            tracing::warn!("background response claim task failed: {err}");
            true
        }
    }
}

fn drop_claim(state: &ThreadBackground) {
    if let Ok(mut claim) = state.claim.lock() {
        claim.take();
    }
}

/// Shuts the thread down. A turn waiting on a background response is stopped without a
/// terminal event and its response keeps running, so a later process can finish the turn.
pub(super) async fn shutdown(session: &Arc<Session>, submission_id: String) -> bool {
    if waiting_turn(session).await {
        state(session).detach.cancel();
        match super::turn_suspension::suspend_turn_and_shutdown(session, submission_id.clone())
            .await
        {
            Ok(SuspendTurnOutcome::Suspended { .. }) => {
                // Another process may collect the response once this one lets go of it.
                drop_claim(&state(session));
                return true;
            }
            Ok(SuspendTurnOutcome::NotActive | SuspendTurnOutcome::UnsupportedTask) => {}
            Err(error) => tracing::warn!(%error, "could not detach background turn"),
        }
    }
    super::handlers::shutdown(session, submission_id).await
}

/// Whether the active root turn is waiting on a pending background response.
pub(super) async fn waiting_turn(session: &Session) -> bool {
    let Some(state) = session
        .services
        .session_extension_data
        .get::<ThreadBackground>()
    else {
        return false;
    };
    let Some(turn_id) = state
        .record
        .lock()
        .await
        .as_ref()
        .and_then(|record| record.pending.as_ref())
        .map(|pending| pending.turn_id.clone())
    else {
        return false;
    };
    let active = session.active_turn.lock().await;
    active
        .as_ref()
        .and_then(|turn| turn.running())
        .is_some_and(|running| {
            running.turn_context.sub_id == turn_id
                && !running.turn_context.session_source.is_non_root_agent()
        })
}

async fn blocking(write: impl FnOnce() -> std::io::Result<()> + Send + 'static) {
    match tokio::task::spawn_blocking(write).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!("failed to update background response marker: {err}"),
        Err(err) => tracing::warn!("background response marker task failed: {err}"),
    }
}

fn unix_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
    })
}

/// Persists the full record; the latest one wins on restore.
async fn persist(session: &Session, record: &Record) -> bool {
    let Ok(value) = serde_json::to_value(record) else {
        return false;
    };
    let patch = WorldStateItem::patch([(KEY.to_owned(), value)].into_iter().collect());
    session
        .persist_rollout_items(&[RolloutItem::WorldState(patch)])
        .await
}
