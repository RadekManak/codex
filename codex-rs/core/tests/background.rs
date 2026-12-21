#![allow(clippy::expect_used)]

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
        codex_protocol::protocol::EventMsg::Warning(warning) => {
            warnings.push(warning.message.clone());
            false
        }
        event => matches!(event, codex_protocol::protocol::EventMsg::TurnComplete(_)),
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
