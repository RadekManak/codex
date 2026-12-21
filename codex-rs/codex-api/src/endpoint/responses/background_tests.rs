use super::*;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

fn request() -> ResponsesApiRequest {
    ResponsesApiRequest {
        request_country: Default::default(),
        model: "gpt-test".into(),
        input: Vec::new(),
        tools: None,
        tool_choice: "auto".into(),
        parallel_tool_calls: false,
        reasoning: None,
        store: false,
        stream: true,
        stream_options: None,
        include: Vec::new(),
        service_tier: None,
        prompt_cache_key: None,
        prompt_cache_options: None,
        text: None,
        client_metadata: None,
        access_programs: None,
    }
}

fn background() -> BackgroundRequest {
    BackgroundRequest {
        window: BackgroundWindow::TwoHours,
        continuation_id: "thread-1".into(),
        detach: CancellationToken::new(),
        observer: None,
        existing: None,
    }
}

#[test]
fn submission_requests_background_without_streaming() {
    let submission = Submission::new(request(), ResponsesOptions::default(), &background())
        .expect("encode submission");
    let body: Value = serde_json::from_slice(submission.body.as_bytes()).expect("json body");

    assert_eq!(
        body,
        json!({
            "model": "gpt-test",
            "stream": false,
            "service_tier": "default",
            "input": [],
            "tool_choice": "auto",
            "parallel_tool_calls": false,
            "reasoning": null,
            "store": false,
            "include": [],
            "background": true,
            "background_options": {
                "completion_window": "2h",
                "continuation_id": "thread-1",
            },
        })
    );
    assert_eq!(
        submission.headers.get(http::header::ACCEPT),
        Some(&HeaderValue::from_static("application/json"))
    );
}

fn message(status: &str) -> Value {
    json!({
        "type": "message",
        "role": "assistant",
        "status": status,
        "content": [{"type": "output_text", "text": "done"}],
    })
}

fn names(events: &[Result<ResponseEvent, ApiError>]) -> Vec<&'static str> {
    events
        .iter()
        .map(|event| match event {
            Ok(ResponseEvent::Created { .. }) => "created",
            Ok(ResponseEvent::OutputItemDone(_)) => "item",
            Ok(ResponseEvent::Completed { .. }) => "completed",
            Ok(_) => "other",
            Err(ApiError::InvalidRequest { .. }) => "final error",
            Err(_) => "retryable error",
        })
        .collect()
}

#[test]
fn completed_response_replays_each_finished_item_once() {
    let response = json!({
        "id": "resp_1",
        "status": "completed",
        "output": [message("completed"), message("incomplete")],
        "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    });

    let events = terminal_events(BackgroundStatus::Completed, response);

    assert_eq!(names(&events), vec!["created", "item", "completed"]);
}

#[test]
fn failed_and_cancelled_responses_end_without_retry() {
    let failed = json!({
        "id": "resp_1",
        "status": "failed",
        "output": [message("completed")],
        "error": {"code": "server_error", "message": "boom"},
    });
    let cancelled = json!({"id": "resp_2", "status": "cancelled", "output": []});

    assert_eq!(
        names(&terminal_events(BackgroundStatus::Failed, failed)),
        vec!["created", "final error"]
    );
    assert_eq!(
        names(&terminal_events(BackgroundStatus::Cancelled, cancelled)),
        vec!["created", "final error"]
    );
}

#[derive(Clone, Default)]
struct NoAuth;

impl crate::AuthProvider for NoAuth {
    fn add_auth_headers(&self, _headers: &mut HeaderMap) -> Result<(), crate::AuthError> {
        Ok(())
    }
}

fn client(server: &MockServer) -> ResponsesClient<codex_http_client::ReqwestTransport> {
    client_with_auth(server, Arc::new(NoAuth))
}

fn client_with_auth(
    server: &MockServer,
    auth: crate::auth::SharedAuthProvider,
) -> ResponsesClient<codex_http_client::ReqwestTransport> {
    let transport = codex_http_client::ReqwestTransport::from_http_client(
        codex_http_client::HttpClientBuilder::new()
            .build_direct()
            .expect("http client"),
    );
    let provider = crate::Provider {
        name: "test".to_string(),
        base_url: format!("{}/v1", server.uri()),
        query_params: None,
        headers: HeaderMap::new(),
        retry: crate::RetryConfig {
            max_attempts: 1,
            base_delay: Duration::from_millis(1),
            retry_429: false,
            retry_5xx: false,
            retry_transport: false,
        },
        stream_idle_timeout: Duration::from_secs(5),
    };
    ResponsesClient::new(transport, provider, auth)
}

fn state(id: &str, status: &str) -> Value {
    json!({"id": id, "status": status, "output": []})
}

fn completed(id: &str) -> Value {
    json!({
        "id": id,
        "status": "completed",
        "output": [message("completed")],
        "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    })
}

async fn mount(server: &MockServer, verb: &str, url: &str, times: u64, response: ResponseTemplate) {
    Mock::given(method(verb))
        .and(path(url))
        .respond_with(response)
        .up_to_n_times(times)
        .mount(server)
        .await;
}

fn json_response(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

async fn start(server: &MockServer, detach: CancellationToken) -> ResponseStream {
    client(server)
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(BackgroundRequest {
                detach,
                ..background()
            }),
            |_| {},
        )
        .await
        .expect("submit background request")
}

type Seen = Arc<std::sync::Mutex<Vec<BackgroundUpdate>>>;

fn recording_observer() -> (BackgroundObserver, Seen) {
    let seen = Seen::default();
    let observer: BackgroundObserver = {
        let seen = Arc::clone(&seen);
        Arc::new(move |update| {
            seen.lock().expect("observer lock").push(update);
            Box::pin(async {})
        })
    };
    (observer, seen)
}

fn statuses(seen: &Seen) -> Vec<String> {
    seen.lock()
        .expect("observer lock")
        .iter()
        .map(|update| match update {
            BackgroundUpdate::Status(pending) => serde_json::to_value(pending.status)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default(),
            BackgroundUpdate::Released { .. } => "released".to_string(),
        })
        .collect()
}

async fn drain(mut stream: ResponseStream) -> Vec<Result<ResponseEvent, ApiError>> {
    let mut events = Vec::new();
    while let Some(event) = stream.rx_event.recv().await {
        events.push(event);
    }
    events
}

async fn count(server: &MockServer, verb: &str, url: &str) -> usize {
    server
        .received_requests()
        .await
        .expect("request recording enabled")
        .iter()
        .filter(|request| request.method.as_str() == verb && request.url.path() == url)
        .count()
}

#[tokio::test]
async fn polls_until_finished_and_delivers_output_once() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    let poll = "/v1/responses/resp_1";
    mount(&server, "GET", poll, 1, ResponseTemplate::new(503)).await;
    mount(
        &server,
        "GET",
        poll,
        2,
        json_response(state("resp_1", "in_progress")),
    )
    .await;
    mount(&server, "GET", poll, 1, json_response(completed("resp_1"))).await;

    let (observer, seen) = recording_observer();
    let stream = client(&server)
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(BackgroundRequest {
                observer: Some(observer),
                ..background()
            }),
            |_| {},
        )
        .await
        .expect("submit background request");

    let events = drain(stream).await;

    assert_eq!(names(&events), vec!["created", "item", "completed"]);
    assert_eq!(
        statuses(&seen),
        vec![
            "queued",
            "in_progress",
            "in_progress",
            "completed",
            "released"
        ]
    );
    assert_eq!(count(&server, "GET", poll).await, 4);
    assert_eq!(count(&server, "POST", "/v1/responses").await, 1);
}

#[tokio::test]
async fn expired_response_is_submitted_once_more() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_2", "queued")),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1,
        ResponseTemplate::new(404),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_2",
        1,
        json_response(completed("resp_2")),
    )
    .await;

    let (observer, seen) = recording_observer();
    let stream = client(&server)
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(BackgroundRequest {
                observer: Some(observer),
                ..background()
            }),
            |_| {},
        )
        .await
        .expect("submit background request");
    let events = drain(stream).await;

    assert_eq!(names(&events), vec!["created", "item", "completed"]);
    assert_eq!(count(&server, "POST", "/v1/responses").await, 2);
    assert_eq!(
        seen.lock().expect("observer lock").last(),
        Some(&BackgroundUpdate::Released {
            id: "resp_2".into()
        })
    );
}

#[tokio::test]
async fn second_expiry_fails_without_another_submission() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_2", "queued")),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1,
        ResponseTemplate::new(404),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_2",
        1,
        ResponseTemplate::new(404),
    )
    .await;

    let events = drain(start(&server, CancellationToken::new()).await).await;

    assert_eq!(names(&events), vec!["final error"]);
    assert_eq!(count(&server, "POST", "/v1/responses").await, 2);
}

#[tokio::test]
async fn failed_poll_ends_without_resubmitting() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    let failed = json!({
        "id": "resp_1",
        "status": "failed",
        "output": [],
        "error": {"code": "server_error", "message": "boom"},
    });
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1,
        json_response(failed),
    )
    .await;

    let events = drain(start(&server, CancellationToken::new()).await).await;

    assert_eq!(names(&events), vec!["created", "final error"]);
    assert_eq!(count(&server, "POST", "/v1/responses").await, 1);
}

async fn wait_for(server: &MockServer, verb: &str, url: &str) -> usize {
    for _ in 0..100 {
        let seen = count(server, verb, url).await;
        if seen > 0 {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    0
}

#[tokio::test]
async fn dropping_the_stream_cancels_the_response() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1000,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "POST",
        "/v1/responses/resp_1/cancel",
        1,
        json_response(state("resp_1", "cancelled")),
    )
    .await;

    drop(start(&server, CancellationToken::new()).await);

    assert_eq!(
        wait_for(&server, "POST", "/v1/responses/resp_1/cancel").await,
        1
    );
}

#[tokio::test]
async fn detached_stream_leaves_the_response_running() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1000,
        json_response(state("resp_1", "queued")),
    )
    .await;
    let detach = CancellationToken::new();

    let stream = start(&server, detach.clone()).await;
    wait_for(&server, "GET", "/v1/responses/resp_1").await;
    detach.cancel();
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        count(&server, "POST", "/v1/responses/resp_1/cancel").await,
        0
    );
}

#[tokio::test]
async fn existing_response_is_polled_without_submitting() {
    let server = MockServer::start().await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_old",
        1,
        json_response(completed("resp_old")),
    )
    .await;
    let (observer, seen) = recording_observer();
    let submitted_at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let stream = client(&server)
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(BackgroundRequest {
                observer: Some(observer),
                existing: Some(PendingResponse {
                    id: "resp_old".into(),
                    window: BackgroundWindow::TwoHours,
                    submitted_at,
                    status: BackgroundStatus::InProgress,
                }),
                ..background()
            }),
            |_| {},
        )
        .await
        .expect("reattach background request");

    let events = drain(stream).await;

    assert_eq!(names(&events), vec!["created", "item", "completed"]);
    assert_eq!(count(&server, "POST", "/v1/responses").await, 0);
    assert_eq!(
        statuses(&seen),
        vec!["in_progress", "completed", "released"]
    );
    let first = seen.lock().expect("observer lock")[0].clone();
    assert_eq!(
        first,
        BackgroundUpdate::Status(PendingResponse {
            id: "resp_old".into(),
            window: BackgroundWindow::TwoHours,
            submitted_at,
            status: BackgroundStatus::InProgress,
        })
    );
}

#[tokio::test]
async fn dropping_the_request_during_submission_cancels_the_response() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")).set_delay(Duration::from_millis(200)),
    )
    .await;
    mount(
        &server,
        "POST",
        "/v1/responses/resp_1/cancel",
        1,
        json_response(state("resp_1", "cancelled")),
    )
    .await;

    let submit = client(&server).stream_request_with_background(
        request(),
        ResponsesOptions::default(),
        Some(background()),
        |_| {},
    );
    let dropped = tokio::time::timeout(Duration::from_millis(50), submit).await;

    assert!(dropped.is_err(), "submission should still be in flight");
    assert_eq!(
        wait_for(&server, "POST", "/v1/responses/resp_1/cancel").await,
        1
    );
}

#[tokio::test]
async fn detached_stream_is_not_released() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    mount(
        &server,
        "GET",
        "/v1/responses/resp_1",
        1000,
        json_response(state("resp_1", "queued")),
    )
    .await;
    let (observer, seen) = recording_observer();
    let detach = CancellationToken::new();
    let stream = client(&server)
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(BackgroundRequest {
                observer: Some(observer),
                detach: detach.clone(),
                ..background()
            }),
            |_| {},
        )
        .await
        .expect("submit background request");
    wait_for(&server, "GET", "/v1/responses/resp_1").await;
    detach.cancel();
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(
        !statuses(&seen).contains(&"released".to_string()),
        "a detached response stays owned by the record"
    );
}

struct RefreshingAuth {
    refreshes: std::sync::atomic::AtomicUsize,
}

impl crate::AuthProvider for RefreshingAuth {
    fn add_auth_headers(&self, _headers: &mut HeaderMap) -> Result<(), crate::AuthError> {
        Ok(())
    }

    fn refresh_after_unauthorized(&self, _rejected: HeaderMap) -> crate::AuthRefreshFuture<'_> {
        self.refreshes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { true })
    }
}

#[tokio::test]
async fn unauthorized_poll_refreshes_auth_and_keeps_polling() {
    let server = MockServer::start().await;
    mount(
        &server,
        "POST",
        "/v1/responses",
        1,
        json_response(state("resp_1", "queued")),
    )
    .await;
    let poll = "/v1/responses/resp_1";
    mount(&server, "GET", poll, 1, ResponseTemplate::new(401)).await;
    mount(&server, "GET", poll, 1, json_response(completed("resp_1"))).await;
    let auth = Arc::new(RefreshingAuth {
        refreshes: Default::default(),
    });

    let stream = client_with_auth(&server, auth.clone())
        .stream_request_with_background(
            request(),
            ResponsesOptions::default(),
            Some(background()),
            |_| {},
        )
        .await
        .expect("submit background request");
    let events = drain(stream).await;

    assert_eq!(names(&events), vec!["created", "item", "completed"]);
    assert_eq!(auth.refreshes.load(std::sync::atomic::Ordering::SeqCst), 1);
}
