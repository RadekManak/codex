#![allow(clippy::expect_used)]

use anyhow::Context;
use anyhow::Result;
use app_test_support::DEFAULT_APP_SERVER_TEST_ARGS;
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
use codex_features::Feature;
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::protocol::EventMsg;
use codex_rollout::RolloutRecorder;
use core_test_support::responses;
use core_test_support::skip_if_no_network;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::path::Path;
use std::process::Stdio;
use tempfile::TempDir;
use tokio::process::Child;
use tokio::process::Command;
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

fn completed_response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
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
    }))
}

async fn wait_for(mut done: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    tokio::time::timeout(TIMEOUT, async {
        while !done().await? {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok(())
    })
    .await?
}

async fn completed_turn(rollout: &Path, turn_id: &str) -> Result<bool> {
    let (items, _, _) = RolloutRecorder::load_rollout_items(rollout).await?;
    Ok(items.iter().any(|item| {
        matches!(item.event_msg(), Some(EventMsg::TurnComplete(event)) if event.turn_id == turn_id)
    }))
}

fn spawn_daemon(codex_home: &Path) -> Result<Child> {
    let socket_path = codex_home.join("daemon.sock");
    Ok(
        Command::new(codex_utils_cargo_bin::cargo_bin("codex-app-server")?)
            .args(["--listen", &format!("unix://{}", socket_path.display())])
            .args(DEFAULT_APP_SERVER_TEST_ARGS)
            .arg("--managed-daemon")
            .env("CODEX_HOME", codex_home)
            .env(
                "CODEX_APP_SERVER_MANAGED_CONFIG_PATH",
                codex_home.join("managed_config.toml"),
            )
            .env(
                codex_app_server_transport::DAEMON_SHUTDOWN_SOCKET_ENV,
                &socket_path,
            )
            .current_dir(codex_home)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?,
    )
}

/// A server that exits while its turn waits on a background response leaves the response
/// running. A daemon started later finds the thread through its marker and finishes the turn
/// by polling that response.
#[tokio::test]
async fn daemon_collects_a_response_left_by_an_exited_server() -> Result<()> {
    daemon_collects_a_response(/*daemon_already_running*/ false).await
}

/// A daemon that is already running notices a response whose server went away without handing
/// it over, as when a terminal closes.
#[tokio::test]
async fn running_daemon_collects_a_response_left_without_handoff() -> Result<()> {
    daemon_collects_a_response(/*daemon_already_running*/ true).await
}

async fn daemon_collects_a_response(daemon_already_running: bool) -> Result<()> {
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
            "status": "in_progress",
            "output": [],
        })))
        .mount(&server)
        .await;
    let codex_home = TempDir::new()?;
    // The exiting server must leave the thread to the daemon this test starts.
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::DaemonAutoStart)
        .write(codex_home.path())?;
    let running_daemon = if daemon_already_running {
        let daemon = spawn_daemon(codex_home.path())?;
        let socket_path = codex_home.path().join("daemon.sock");
        wait_for(async || Ok(socket_path.exists())).await?;
        Some(daemon)
    } else {
        None
    };

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let ThreadStartResponse { thread, .. } = app
        .start_thread(ThreadStartParams {
            service_tier: Some(Some("background-2h".to_string())),
            ..Default::default()
        })
        .await?;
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
                ..Default::default()
            },
        })
        .await?;
    let marker = codex_home
        .path()
        .join("background-responses")
        .join(format!("{}.json", thread.id));
    wait_for(async || Ok(marker.exists())).await?;
    app.shutdown_gracefully().await?;

    let rollout = thread.path.context("rollout path")?;
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(
        (
            requests
                .iter()
                .any(|request| request.url.path().ends_with("/cancel")),
            marker.exists(),
            completed_turn(&rollout, &turn.turn.id).await?,
        ),
        (false, true, false)
    );

    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(completed_response())
        .mount(&server)
        .await;
    let _daemon = match running_daemon {
        Some(daemon) => daemon,
        None => spawn_daemon(codex_home.path())?,
    };

    wait_for(async || completed_turn(&rollout, &turn.turn.id).await).await?;
    wait_for(async || Ok(!marker.exists())).await?;
    let posts = server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|request| {
            request.method == wiremock::http::Method::POST
                && request.url.path().starts_with("/v1/responses")
        })
        .count();
    assert_eq!(posts, 0);
    Ok(())
}
