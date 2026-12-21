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
