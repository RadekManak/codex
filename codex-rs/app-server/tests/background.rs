#![allow(clippy::expect_used)]

use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_protocol::ThreadActiveFlag;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadStatus;
use codex_app_server_protocol::ThreadStatusChangedNotification;
use codex_app_server_protocol::TurnBackgroundResponseUpdatedNotification;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::UserInput;
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use core_test_support::responses;
use core_test_support::skip_if_no_network;
use pretty_assertions::assert_eq;
use serde_json::json;
use tempfile::TempDir;
use wiremock::Mock;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Debug, PartialEq)]
enum Seen {
    Status(ThreadStatus),
    Background(BackgroundStatus),
}

#[tokio::test]
async fn background_turn_reports_progress_and_waiting_flag() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_1",
            "status": "queued",
            "output": [],
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_1",
            "status": "completed",
            "output": [{
                "type": "message",
                "id": "msg_1",
                "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": "Done", "annotations": []}],
            }],
            "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
        })))
        .mount(&server)
        .await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let ThreadStartResponse {
        thread,
        service_tier,
        ..
    } = app
        .start_thread(ThreadStartParams {
            service_tier: Some(Some("background-2h".to_string())),
            ..Default::default()
        })
        .await?;
    assert_eq!(service_tier.as_deref(), Some("background-2h"));
    let turn: TurnStartResponse = app
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: thread.id.clone(),
                client_user_message_id: None,
                input: vec![UserInput::Text {
                    text: "take your time".to_string(),
                    text_elements: Vec::new(),
                }],
                // Clients such as the TUI send the thread's reported tier with each turn.
                service_tier: Some(service_tier),
                ..Default::default()
            },
        })
        .await?;

    let mut seen = Vec::new();
    let mut updates = Vec::new();
    while seen.last() != Some(&Seen::Status(ThreadStatus::Idle)) {
        let JSONRPCMessage::Notification(notification) =
            tokio::time::timeout(TIMEOUT, app.read_next_message()).await??
        else {
            continue;
        };
        let params = notification.params.unwrap_or_default();
        match notification.method.as_str() {
            "thread/status/changed" => {
                let changed: ThreadStatusChangedNotification = serde_json::from_value(params)?;
                seen.push(Seen::Status(changed.status));
            }
            "turn/backgroundResponse/updated" => {
                let update: TurnBackgroundResponseUpdatedNotification =
                    serde_json::from_value(params)?;
                seen.push(Seen::Background(update.status));
                updates.push(update);
            }
            _ => {}
        }
    }

    let active =
        |active_flags: Vec<ThreadActiveFlag>| Seen::Status(ThreadStatus::Active { active_flags });
    assert_eq!(
        seen,
        vec![
            active(Vec::new()),
            active(vec![ThreadActiveFlag::WaitingOnModel]),
            Seen::Background(BackgroundStatus::Queued),
            active(Vec::new()),
            Seen::Background(BackgroundStatus::Completed),
            Seen::Status(ThreadStatus::Idle),
        ]
    );
    let first = &updates[0];
    assert_eq!(
        (
            first.thread_id.as_str(),
            first.turn_id.as_str(),
            first.response_id.as_str(),
            first.window,
            first.first_request,
            first.target_at - first.submitted_at,
            updates[1].submitted_at,
        ),
        (
            thread.id.as_str(),
            turn.turn.id.as_str(),
            "resp_1",
            BackgroundWindow::TwoHours,
            true,
            2 * 60 * 60 * 1000,
            first.submitted_at,
        )
    );
    Ok(())
}
