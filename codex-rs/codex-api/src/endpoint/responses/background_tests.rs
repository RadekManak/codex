use super::*;
use pretty_assertions::assert_eq;
use serde_json::json;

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

    let events = terminal_events(Status::Completed, response);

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
        names(&terminal_events(Status::Failed, failed)),
        vec!["created", "final error"]
    );
    assert_eq!(
        names(&terminal_events(Status::Cancelled, cancelled)),
        vec!["created", "final error"]
    );
}
