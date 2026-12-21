//! The `/background` command, and the status line for turns queued behind a completion window.

use super::*;
use crate::app_server_session::ThreadSettingsOwner;
use chrono::DateTime;
use chrono::TimeZone;
use codex_app_server_protocol::TurnBackgroundResponseUpdatedNotification;
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::config_types::SERVICE_TIER_DEFAULT_REQUEST_VALUE;

const USAGE: &str = "Usage: /background [2h|8h|off]";

/// Models documented to accept 2h and 8h windows. The API rejects a window on other models.
/// Models added later only cause a warning here, never a refusal.
const WINDOW_MODELS: &[&str] = &[
    "gpt-6.3-astra",
    "gpt-6.2-astra",
    "gpt-6.2-sol",
    "gpt-6.1-terra",
    "gpt-6-luna",
];

/// Responses queued for longer than this are waiting on the window, not about to run.
/// Follow-ups under a warm continuation leave the queue within seconds.
const QUEUED_NOTICE_AFTER_MS: i64 = 60_000;

impl ChatWidget {
    fn background_window(&self) -> Option<BackgroundWindow> {
        self.current_service_tier()
            .and_then(BackgroundWindow::from_service_tier)
    }

    pub(super) fn show_background_window(&mut self) {
        let message = match self.background_window() {
            Some(window) => format!("Background window: up to {}.", window_label(window)),
            None => "Background window: off.".to_string(),
        };
        self.add_info_message(message, Some(USAGE.to_string()));
    }

    /// Applies to this thread only, so new threads never start with a long wait by surprise.
    pub(super) fn select_background_window(&mut self, choice: &str) {
        let window = match choice.to_ascii_lowercase().as_str() {
            "2h" => Some(BackgroundWindow::TwoHours),
            "8h" => Some(BackgroundWindow::EightHours),
            "off" => None,
            _ => {
                self.add_error_message(USAGE.to_string());
                return;
            }
        };
        if self.thread_params_mode.settings_owner() == ThreadSettingsOwner::Server {
            self.add_error_message(
                "Background windows are unavailable in Cloud conversations.".to_string(),
            );
            return;
        }
        if self.thread_id().is_none() {
            self.add_error_message(
                "Session is still starting; try /background again in a moment.".to_string(),
            );
            return;
        }
        let Some(window) = window else {
            // Turning off a window that is not set must not reset another speed.
            if self.background_window().is_some() {
                self.set_thread_service_tier(Some(SERVICE_TIER_DEFAULT_REQUEST_VALUE.to_string()));
            }
            self.add_info_message(
                "Background window off for this thread.".to_string(),
                /*hint*/ None,
            );
            return;
        };
        self.set_thread_service_tier(Some(window.service_tier().to_string()));
        self.add_info_message(
            format!(
                "Responses in this thread can now take up to {}.",
                window_label(window)
            ),
            Some("Use /background off for normal requests.".to_string()),
        );
        let model = self.current_model().to_string();
        self.warn_if_background_window_unsupported(&model);
    }

    pub(super) fn warn_if_background_window_unsupported(&mut self, model: &str) {
        if self.background_window().is_some() && !WINDOW_MODELS.contains(&model) {
            self.add_to_history(crate::history_cell::new_visible_warning_event(format!(
                "{model} is not known to support background windows, so its turns may be \
                 rejected. Use /background off, or switch to one of: {}.",
                WINDOW_MODELS.join(", ")
            )));
            self.request_redraw();
        }
    }

    pub(super) fn on_background_response_updated(
        &mut self,
        notification: TurnBackgroundResponseUpdatedNotification,
    ) {
        if !self.turn_lifecycle.agent_turn_running
            || self.turn_lifecycle.last_turn_id.as_deref() != Some(notification.turn_id.as_str())
        {
            return;
        }
        match waiting_header(&notification, Local::now()) {
            Some(header) => {
                self.bottom_pane.ensure_status_indicator();
                self.set_status_header(header);
            }
            None => self.restore_reasoning_status_header(),
        }
    }
}

fn window_label(window: BackgroundWindow) -> &'static str {
    match window {
        BackgroundWindow::TwoHours => "2 hours",
        BackgroundWindow::EightHours => "8 hours",
    }
}

/// For example `Queued in background · done by 03:26 at the latest · /quit leaves it running`.
///
/// Returns `None` once the model is running, and for short queue waits, so quick
/// follow-ups and long reasoning keep the ordinary status line.
fn waiting_header<Tz: TimeZone>(
    notification: &TurnBackgroundResponseUpdatedNotification,
    now: DateTime<Tz>,
) -> Option<String>
where
    Tz::Offset: std::fmt::Display,
{
    if notification.status != BackgroundStatus::Queued
        || now.timestamp_millis() - notification.submitted_at < QUEUED_NOTICE_AFTER_MS
    {
        return None;
    }
    let deadline =
        DateTime::from_timestamp_millis(notification.target_at)?.with_timezone(&now.timezone());
    let format = if deadline.date_naive() == now.date_naive() {
        "%H:%M"
    } else {
        "%a %H:%M"
    };
    Some(format!(
        "Queued in background · done by {} at the latest · /quit leaves it running",
        deadline.format(format)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use pretty_assertions::assert_eq;

    const MINUTE: i64 = 60_000;

    /// Submitted at 2026-12-22 01:26 UTC.
    const SUBMITTED_AT: i64 = 1_797_902_760_000;

    fn notification(
        window: BackgroundWindow,
        status: BackgroundStatus,
    ) -> TurnBackgroundResponseUpdatedNotification {
        TurnBackgroundResponseUpdatedNotification {
            thread_id: "thread".to_string(),
            turn_id: "turn".to_string(),
            response_id: "resp_1".to_string(),
            window,
            submitted_at: SUBMITTED_AT,
            target_at: SUBMITTED_AT + i64::try_from(window.duration().as_millis()).unwrap(),
            status,
            first_request: true,
        }
    }

    fn at(ms: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(ms).expect("valid timestamp")
    }

    #[test]
    fn long_queue_waits_show_the_window_deadline() {
        assert_eq!(
            waiting_header(
                &notification(BackgroundWindow::TwoHours, BackgroundStatus::Queued),
                at(SUBMITTED_AT + 8 * MINUTE),
            )
            .as_deref(),
            Some("Queued in background · done by 03:26 at the latest · /quit leaves it running")
        );
        assert_eq!(
            waiting_header(
                &notification(BackgroundWindow::EightHours, BackgroundStatus::Queued),
                at(SUBMITTED_AT + 2 * MINUTE),
            )
            .as_deref(),
            Some("Queued in background · done by 09:26 at the latest · /quit leaves it running")
        );
    }

    #[test]
    fn deadlines_on_another_day_name_the_day() {
        let late = TurnBackgroundResponseUpdatedNotification {
            submitted_at: SUBMITTED_AT + 20 * 60 * MINUTE,
            target_at: SUBMITTED_AT + 28 * 60 * MINUTE,
            ..notification(BackgroundWindow::EightHours, BackgroundStatus::Queued)
        };
        assert_eq!(
            waiting_header(&late, at(SUBMITTED_AT + 21 * 60 * MINUTE)).as_deref(),
            Some(
                "Queued in background · done by Wed 05:26 at the latest · /quit leaves it running"
            )
        );
    }

    #[test]
    fn short_queue_waits_and_running_responses_keep_the_ordinary_status() {
        let window = BackgroundWindow::TwoHours;
        let cases = [
            (BackgroundStatus::Queued, 10_000),
            (BackgroundStatus::InProgress, 30 * MINUTE),
            (BackgroundStatus::Completed, 30 * MINUTE),
        ];
        for (status, elapsed) in cases {
            assert_eq!(
                waiting_header(&notification(window, status), at(SUBMITTED_AT + elapsed)),
                None,
                "{status:?} after {elapsed} ms"
            );
        }
    }

    /// Returns the tier sent for the thread, whether a default was saved, and the shown text.
    fn drain(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<AppEvent>,
    ) -> (Option<String>, bool, String) {
        let (mut tier, mut persisted, mut text) = (None, false, String::new());
        while let Ok(event) = rx.try_recv() {
            match event {
                AppEvent::CodexOp(AppCommand::OverrideTurnContext {
                    service_tier: Some(service_tier),
                    ..
                }) => tier = service_tier,
                AppEvent::PersistServiceTierSelection { .. } => persisted = true,
                AppEvent::InsertHistoryCell(cell) => {
                    for line in cell.display_lines(/*width*/ 400) {
                        text.push_str(&line.to_string());
                        text.push('\n');
                    }
                }
                _ => {}
            }
        }
        (tier, persisted, text)
    }

    #[tokio::test]
    async fn background_command_sets_the_window_for_this_thread_only() {
        let (mut chat, _tx, mut rx, _op_rx) =
            crate::chatwidget::tests::make_chatwidget_manual_with_sender().await;
        chat.set_model("gpt-6.3-astra");
        chat.thread_id = Some(ThreadId::new());

        for (choice, expected) in [
            ("2h", "background-2h"),
            ("8H", "background-8h"),
            ("off", "default"),
        ] {
            chat.dispatch_command_with_args(
                SlashCommand::Background,
                choice.to_string(),
                Vec::new(),
            );
            let (tier, persisted, text) = drain(&mut rx);
            assert_eq!((tier.as_deref(), persisted), (Some(expected), false));
            assert!(!text.contains("not known to support"), "{text}");
        }

        // Without a window, `off` leaves the thread's speed alone.
        chat.dispatch_command_with_args(SlashCommand::Background, "off".into(), Vec::new());
        assert_eq!(drain(&mut rx).0, None);

        chat.dispatch_command_with_args(SlashCommand::Background, "4h".into(), Vec::new());
        let (tier, _, text) = drain(&mut rx);
        assert_eq!(tier, None);
        assert!(text.contains(USAGE), "{text}");
    }

    #[tokio::test]
    async fn unsupported_models_warn_only_while_a_window_is_set() {
        let (mut chat, _tx, mut rx, _op_rx) =
            crate::chatwidget::tests::make_chatwidget_manual_with_sender().await;
        chat.set_model("gpt-6.3-astra");
        chat.thread_id = Some(ThreadId::new());
        chat.set_model("gpt-6.1-sol");
        assert!(!drain(&mut rx).2.contains("not known to support"));

        chat.dispatch_command_with_args(SlashCommand::Background, "2h".into(), Vec::new());
        assert!(
            drain(&mut rx)
                .2
                .contains("gpt-6.1-sol is not known to support")
        );
        chat.set_model("gpt-6.2-sol");
        assert!(!drain(&mut rx).2.contains("not known to support"));
        chat.set_model("gpt-6-sol");
        assert!(
            drain(&mut rx)
                .2
                .contains("gpt-6-sol is not known to support")
        );
    }

    #[test]
    fn background_windows_survive_catalog_and_speed_gates() {
        let models = crate::test_support::TEST_MODEL_PRESETS.clone();
        let model = models.first().expect("test model preset").model.clone();
        let mut speed_gated = codex_features::Features::with_defaults();
        speed_gated.disable(codex_features::Feature::FastMode);
        for features in [codex_features::Features::with_defaults(), speed_gated] {
            for tier in ["background-2h", "background-8h"] {
                assert_eq!(
                    crate::service_tier_resolution::service_tier_update_for_core(
                        Some(tier),
                        /*fast_default_opt_out*/ None,
                        &features,
                        &model,
                        &models,
                    ),
                    Some(Some(tier.to_string()))
                );
                assert_eq!(
                    crate::service_tier_resolution::launch_service_tier(
                        Some(Some(tier.to_string())),
                        /*fast_default_opt_out*/ None,
                        &features,
                    ),
                    Some(Some(tier.to_string()))
                );
            }
        }
    }
}
