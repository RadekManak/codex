#![allow(clippy::expect_used)]

use codex_protocol::protocol::EventMsg;
use core_test_support::responses;
use core_test_support::skip_if_no_network;
use core_test_support::test_codex::TestCodex;
use core_test_support::test_codex::test_codex;
use core_test_support::wait_for_event;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

fn completed_response(id: &str, text: &str) -> Value {
    json!({
        "id": id,
        "object": "response",
        "status": "completed",
        "output": [{
            "type": "message",
            "id": format!("msg_{id}"),
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }],
        "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    })
}

async fn mount_completed(server: &MockServer, id: &str, text: &str) {
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(completed_response(id, text)))
        .up_to_n_times(1)
        .mount(server)
        .await;
}

/// Runs one turn and returns the warnings emitted before it completed.
async fn run_turn(test: &TestCodex, prompt: &str) -> anyhow::Result<Vec<String>> {
    test.start_text_turn(prompt).await?;
    let mut warnings = Vec::new();
    wait_for_event(&test.codex, |event| match event {
        EventMsg::Warning(warning) => {
            warnings.push(warning.message.clone());
            false
        }
        event => matches!(event, EventMsg::TurnComplete(_)),
    })
    .await;
    Ok(warnings)
}

async fn responses_posts(server: &MockServer) -> Vec<wiremock::Request> {
    server
        .received_requests()
        .await
        .expect("request recording enabled")
        .into_iter()
        .filter(|request| request.url.path() == "/v1/responses")
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_window_submits_over_http_without_streaming() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    mount_completed(&server, "resp_1", "done").await;
    let test = test_codex()
        .with_config(|config| {
            config.service_tier = Some("background-2h".to_string());
            config.model_provider.supports_websockets = true;
        })
        .build(&server)
        .await?;

    let warnings = run_turn(&test, "hello").await?;

    let requests = responses_posts(&server).await;
    assert_eq!(
        requests
            .iter()
            .map(|request| request.method.as_str())
            .collect::<Vec<_>>(),
        vec!["POST"],
        "background requests must not open a websocket"
    );
    let body: Value = serde_json::from_slice(&requests[0].body)?;
    let thread_id = test.session_configured.thread_id.to_string();
    assert_eq!(
        (
            &body["background"],
            &body["service_tier"],
            &body["stream"],
            &body["background_options"],
            body.get("stream_options"),
            body.get("previous_response_id"),
            &body["store"],
        ),
        (
            &json!(true),
            &json!("default"),
            &json!(false),
            &json!({"completion_window": "2h", "continuation_id": thread_id}),
            None,
            None,
            &json!(false),
        )
    );
    assert_eq!(
        warnings
            .iter()
            .filter(|warning| warning.contains("service tier"))
            .collect::<Vec<_>>(),
        Vec::<&String>::new()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_window_request_keeps_streaming_shape() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    let mock = responses::mount_sse_once(&server, responses::sse_completed("resp_1")).await;
    let test = test_codex().build(&server).await?;

    run_turn(&test, "hello").await?;

    let body = mock.single_request().body_json();
    assert_eq!(
        (
            &body["stream"],
            body.get("background"),
            body.get("background_options"),
            body.get("service_tier"),
        ),
        (&json!(true), None, None, None)
    );
    Ok(())
}

fn background_config(config: &mut codex_core::config::Config) {
    config.service_tier = Some("background-2h".to_string());
}

fn continuation_id(request: &wiremock::Request) -> Value {
    let body: Value = serde_json::from_slice(&request.body).expect("json body");
    body["background_options"]["continuation_id"].clone()
}

async fn wait_for_path(server: &MockServer, verb: &str, url: &str) -> usize {
    for _ in 0..200 {
        let seen = server
            .received_requests()
            .await
            .expect("request recording enabled")
            .iter()
            .filter(|request| request.method.as_str() == verb && request.url.path() == url)
            .count();
        if seen > 0 {
            return seen;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follow_up_turns_reuse_the_continuation_id() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    mount_completed(&server, "resp_1", "first").await;
    mount_completed(&server, "resp_2", "second").await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    run_turn(&test, "first").await?;
    run_turn(&test, "second").await?;

    let requests = responses_posts(&server).await;
    let thread_id = json!(test.session_configured.thread_id.to_string());
    assert_eq!(
        requests.iter().map(continuation_id).collect::<Vec<_>>(),
        vec![thread_id.clone(), thread_id]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forks_keep_the_parent_continuation_id() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    mount_completed(&server, "resp_1", "parent").await;
    mount_completed(&server, "resp_2", "fork").await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;
    run_turn(&test, "parent").await?;

    let fork = test
        .thread_manager
        .fork_legacy_thread(
            codex_core::ForkSnapshot::TruncateBeforeNthUserMessage(usize::MAX),
            codex_core::StartThreadOptions::new(test.config.clone()),
            test.codex.rollout_path().expect("rollout path"),
        )
        .await?;
    fork.thread
        .start_or_steer_turn(codex_core::TurnInputRequest::user_input(vec![
            codex_protocol::user_input::UserInput::Text {
                text: "fork".into(),
                text_elements: Vec::new(),
            },
        ]))
        .await?;
    wait_for_event(&fork.thread, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;

    let requests = responses_posts(&server).await;
    let parent_id = json!(test.session_configured.thread_id.to_string());
    assert_ne!(fork.thread_id, test.session_configured.thread_id);
    assert_eq!(
        requests.iter().map(continuation_id).collect::<Vec<_>>(),
        vec![parent_id.clone(), parent_id]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_cancels_the_pending_response() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    let queued = json!({"id": "resp_1", "status": "queued", "output": []});
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(queued.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(queued))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses/resp_1/cancel"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "resp_1", "status": "cancelled", "output": []})),
        )
        .mount(&server)
        .await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    test.start_text_turn("wait").await?;
    assert_eq!(wait_for_path(&server, "POST", "/v1/responses").await, 1);
    test.codex
        .submit(codex_protocol::protocol::Op::Interrupt)
        .await?;
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnAborted(_))
    })
    .await;

    assert_eq!(
        wait_for_path(&server, "POST", "/v1/responses/resp_1/cancel").await,
        1
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_response_ends_the_turn_without_resubmitting() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "resp_1",
            "status": "failed",
            "output": [],
            "error": {"code": "server_error", "message": "boom"},
        })))
        .mount(&server)
        .await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    test.start_text_turn("fail").await?;
    let mut error = None;
    wait_for_event(&test.codex, |event| match event {
        EventMsg::Error(event) => {
            error = Some(event.message.clone());
            false
        }
        event => matches!(event, EventMsg::TurnComplete(_)),
    })
    .await;

    let error = error.expect("turn error");
    assert!(error.contains("resp_1"), "unexpected error: {error}");
    assert_eq!(responses_posts(&server).await.len(), 1);
    Ok(())
}

fn marker_path(test: &TestCodex) -> std::path::PathBuf {
    codex_core::background_responses::marker_dir(test.home.path())
        .join(format!("{}.json", test.session_configured.thread_id))
}

/// The latest background record in the thread's rollout.
async fn background_record(test: &TestCodex) -> Value {
    let rollout = tokio::fs::read_to_string(test.codex.rollout_path().expect("rollout path"))
        .await
        .expect("read rollout");
    rollout
        .lines()
        .rev()
        .filter_map(|line| codex_rollout::parse_rollout_line(line).ok())
        .filter_map(|line| match line.item {
            codex_rollout::RolloutItem::WorldState(state) => {
                state.state.get("codex_background").cloned()
            }
            _ => None,
        })
        .next()
        .unwrap_or(Value::Null)
}

async fn rollout_has_turn_end(test: &TestCodex) -> bool {
    let rollout = tokio::fs::read_to_string(test.codex.rollout_path().expect("rollout path"))
        .await
        .expect("read rollout");
    rollout
        .lines()
        .filter_map(|line| codex_rollout::parse_rollout_line(line).ok())
        .any(|line| {
            matches!(
                line.item,
                codex_rollout::RolloutItem::EventMsg {
                    event: EventMsg::TurnAborted(_) | EventMsg::TurnComplete(_),
                    ..
                }
            )
        })
}

async fn mount_queued(server: &MockServer, id: &str) {
    let queued = json!({"id": id, "status": "queued", "output": []});
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_json(queued.clone()))
        .up_to_n_times(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/v1/responses/{id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(queued))
        .mount(server)
        .await;
}

async fn start_waiting_turn(test: &TestCodex, server: &MockServer) -> String {
    test.start_text_turn("wait").await.expect("start turn");
    let EventMsg::TurnStarted(started) = wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnStarted(_))
    })
    .await
    else {
        unreachable!("wait_for_event returned unexpected event");
    };
    assert!(wait_for_path(server, "GET", "/v1/responses/resp_1").await > 0);
    started.turn_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_response_is_recorded_until_delivered() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "resp_1", "status": "queued", "output": []})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "resp_1", "status": "in_progress", "output": []})),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(completed_response("resp_1", "done"))
                .set_delay(std::time::Duration::from_millis(500)),
        )
        .mount(&server)
        .await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    let turn_id = start_waiting_turn(&test, &server).await;
    test.codex.flush_rollout().await?;
    let marker: Value = serde_json::from_slice(&std::fs::read(marker_path(&test))?)?;
    let record = background_record(&test).await;
    let thread_id = test.session_configured.thread_id.to_string();
    assert_eq!(
        (
            &marker["thread_id"],
            &marker["turn_id"],
            &marker["response_id"],
            &marker["window"],
        ),
        (
            &json!(thread_id),
            &json!(turn_id),
            &json!("resp_1"),
            &json!("2h")
        )
    );
    assert_eq!(
        (
            &record["completed"],
            &record["pending"]["response_id"],
            &record["pending"]["turn_id"],
            &record["pending"]["submitted_at"],
        ),
        (
            &json!(false),
            &json!("resp_1"),
            &json!(turn_id),
            &marker["submitted_at"],
        )
    );

    let mut first_requests = Vec::new();
    wait_for_event(&test.codex, |event| match event {
        EventMsg::BackgroundResponseUpdated(update) => {
            first_requests.push(update.first_request);
            false
        }
        event => matches!(event, EventMsg::TurnComplete(_)),
    })
    .await;
    test.codex.flush_rollout().await?;

    assert!(
        !marker_path(&test).exists(),
        "delivered response keeps its marker"
    );
    let record = background_record(&test).await;
    assert_eq!(
        (&record["completed"], record.get("pending")),
        (&json!(true), None)
    );
    assert!(first_requests.iter().all(|first| *first));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follow_up_after_a_completed_response_is_not_first() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    mount_completed(&server, "resp_1", "first").await;
    mount_completed(&server, "resp_2", "second").await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    let mut first_requests = Vec::new();
    for prompt in ["first", "second"] {
        test.start_text_turn(prompt).await?;
        wait_for_event(&test.codex, |event| match event {
            EventMsg::BackgroundResponseUpdated(update) => {
                first_requests.push(update.first_request);
                false
            }
            event => matches!(event, EventMsg::TurnComplete(_)),
        })
        .await;
    }

    assert_eq!(first_requests, vec![true, false]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_leaves_the_response_running_and_resume_collects_it() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    mount_queued(&server, "resp_1").await;
    let mut builder = test_codex().with_config(background_config);
    let test = builder.build(&server).await?;
    let turn_id = start_waiting_turn(&test, &server).await;

    test.codex
        .submit(codex_protocol::protocol::Op::Shutdown)
        .await?;
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::ShutdownComplete)
    })
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let cancels = server
        .received_requests()
        .await
        .expect("request recording enabled")
        .iter()
        .filter(|request| request.url.path() == "/v1/responses/resp_1/cancel")
        .count();
    assert_eq!(cancels, 0, "shutdown must not cancel the response");
    assert!(marker_path(&test).exists());
    assert!(!rollout_has_turn_end(&test).await);
    assert_eq!(
        background_record(&test).await["pending"]["response_id"],
        json!("resp_1")
    );

    // A later process collects the stored response under the original turn.
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/v1/responses/resp_1"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(completed_response("resp_1", "done")),
        )
        .mount(&server)
        .await;
    let rollout_path = test.codex.rollout_path().expect("rollout path");
    test.thread_manager
        .remove_thread(&test.session_configured.thread_id)
        .await;
    let resumed = builder
        .resume(&server, Arc::clone(&test.home), rollout_path)
        .await?;

    let mut updates = Vec::new();
    let completed = wait_for_event(&resumed.codex, |event| match event {
        EventMsg::BackgroundResponseUpdated(update) => {
            updates.push(update.clone());
            false
        }
        event => matches!(event, EventMsg::TurnComplete(_)),
    })
    .await;
    let EventMsg::TurnComplete(completed) = completed else {
        unreachable!("wait_for_event returned unexpected event");
    };

    assert_eq!(completed.turn_id, turn_id);
    assert_eq!(
        responses_posts(&server).await.len(),
        0,
        "resume must not resubmit"
    );
    assert_eq!(
        updates
            .iter()
            .map(|update| (update.response_id.as_str(), update.first_request))
            .collect::<Vec<_>>(),
        vec![("resp_1", true), ("resp_1", true)]
    );
    assert!(!marker_path(&test).exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_during_submission_cancels_the_response() -> anyhow::Result<()> {
    skip_if_no_network!(Ok(()));

    let server = responses::start_mock_server().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "resp_1", "status": "queued", "output": []}))
                .set_delay(std::time::Duration::from_millis(500)),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses/resp_1/cancel"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "resp_1", "status": "cancelled", "output": []})),
        )
        .mount(&server)
        .await;
    let test = test_codex()
        .with_config(background_config)
        .build(&server)
        .await?;

    test.start_text_turn("wait").await?;
    assert_eq!(wait_for_path(&server, "POST", "/v1/responses").await, 1);
    test.codex
        .submit(codex_protocol::protocol::Op::Interrupt)
        .await?;
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnAborted(_))
    })
    .await;

    assert_eq!(
        wait_for_path(&server, "POST", "/v1/responses/resp_1/cancel").await,
        1
    );
    for _ in 0..40 {
        if !marker_path(&test).exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(!marker_path(&test).exists());
    Ok(())
}
