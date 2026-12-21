//! Responses API background mode: submit without streaming, then deliver the
//! finished Response as the stream events Codex already consumes.

use super::ResponsesClient;
use super::ResponsesOptions;
use crate::common::ResponseEvent;
use crate::common::ResponseStream;
use crate::common::ResponsesApiRequest;
use crate::common::with_tool_results;
use crate::error::ApiError;
use crate::requests::Compression;
use crate::requests::headers::build_session_headers;
use crate::requests::headers::insert_header;
use crate::requests::headers::subagent_header;
use crate::sse::responses::ResponsesEventError;
use crate::sse::responses::ResponsesStreamEvent;
use crate::sse::responses::process_responses_event;
use codex_client::EncodedJsonBody;
use codex_client::HttpTransport;
use codex_client::RequestCompression;
use codex_client::TransportError;
use codex_http_client::CodexHeaderMap;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::config_types::SERVICE_TIER_DEFAULT_REQUEST_VALUE;
use futures::TryStreamExt;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

/// Per-request background settings chosen by the thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackgroundRequest {
    pub window: BackgroundWindow,
    /// Follow-ups that reuse this ID get queue priority.
    pub continuation_id: String,
}

#[derive(Serialize)]
struct BackgroundBody<'a> {
    #[serde(flatten)]
    request: &'a ResponsesApiRequest,
    background: bool,
    background_options: BackgroundOptions<'a>,
}

#[derive(Serialize)]
struct BackgroundOptions<'a> {
    completion_window: BackgroundWindow,
    continuation_id: &'a str,
}

/// An encoded submission that can be sent again after the stored response expires.
struct Submission {
    body: EncodedJsonBody,
    headers: HeaderMap,
    compression: RequestCompression,
}

impl Submission {
    fn new(
        mut request: ResponsesApiRequest,
        options: ResponsesOptions,
        background: &BackgroundRequest,
    ) -> Result<Self, ApiError> {
        let ResponsesOptions {
            session_id,
            thread_id,
            session_source,
            extra_headers,
            compression,
            tool_results,
            turn_state: _,
        } = options;
        // The API rejects streaming for 2h and 8h windows.
        request.stream = false;
        request.stream_options = None;
        request.service_tier = Some(SERVICE_TIER_DEFAULT_REQUEST_VALUE.to_owned());
        let body = EncodedJsonBody::encode(&BackgroundBody {
            request: &request,
            background: true,
            background_options: BackgroundOptions {
                completion_window: background.window,
                continuation_id: &background.continuation_id,
            },
        })
        .map_err(|e| ApiError::Stream(format!("failed to encode responses request: {e}")))?;
        let body = match std::str::from_utf8(body.as_bytes())
            .ok()
            .filter(|_| !tool_results.is_empty())
            .and_then(|json| with_tool_results(json, &tool_results))
        {
            Some(json) => body.with_private_json(json),
            None => body,
        };
        let mut headers = extra_headers;
        if let Some(thread_id) = &thread_id {
            insert_header(&mut headers, "x-client-request-id", thread_id);
        }
        headers.extend(build_session_headers(session_id, thread_id));
        if let Some(subagent) = subagent_header(&session_source) {
            insert_header(&mut headers, "x-openai-subagent", &subagent);
        }
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        Ok(Self {
            body,
            headers,
            compression: match compression {
                Compression::None => RequestCompression::None,
                Compression::Zstd => RequestCompression::Zstd,
            },
        })
    }
}

impl<T: HttpTransport + 'static> ResponsesClient<T> {
    /// Streams `request`, or submits it in background mode when `background` is set.
    ///
    /// Observes the encoded request before private connector results are attached.
    pub async fn stream_request_with_background(
        self,
        request: ResponsesApiRequest,
        options: ResponsesOptions,
        background: Option<BackgroundRequest>,
        on_encoded: impl FnOnce(&bytes::Bytes),
    ) -> Result<ResponseStream, ApiError> {
        match background {
            Some(background) => {
                self.background_request(request, options, background, on_encoded)
                    .await
            }
            None => {
                self.stream_request_with_observer(request, options, on_encoded)
                    .await
            }
        }
    }

    async fn background_request(
        self,
        request: ResponsesApiRequest,
        options: ResponsesOptions,
        background: BackgroundRequest,
        on_encoded: impl FnOnce(&bytes::Bytes),
    ) -> Result<ResponseStream, ApiError> {
        let submission = Submission::new(request, options, &background)?;
        on_encoded(submission.body.shared_bytes());
        let (response, upstream_request_id) = self.submit(&submission).await?;
        let (tx_event, rx_event) = mpsc::channel(16);
        tokio::spawn(async move {
            let events = match response_status(&response) {
                Some(status) if status.is_terminal() => terminal_events(status, response),
                _ => vec![Err(ApiError::InvalidRequest {
                    message: format!(
                        "Background response {} has not finished.",
                        response_id(&response)
                    ),
                })],
            };
            for event in events {
                if tx_event.send(event).await.is_err() {
                    return;
                }
            }
        });
        Ok(ResponseStream {
            routing_affinity: None,
            rx_event,
            upstream_request_id,
            interrupt: None,
        })
    }

    async fn submit(&self, submission: &Submission) -> Result<(Value, Option<String>), ApiError> {
        let response = self
            .session
            .stream_encoded_json_with(
                Method::POST,
                "/responses",
                submission.headers.clone(),
                Some(submission.body.clone()),
                |req| req.compression = submission.compression,
            )
            .await?;
        let request_id = CodexHeaderMap::from_http(&response.headers)
            .preferred_request_id()
            .map(str::to_owned);
        let bytes: Vec<u8> = response
            .bytes
            .try_fold(Vec::new(), |mut body, chunk| async move {
                body.extend_from_slice(&chunk);
                Ok(body)
            })
            .await
            .map_err(ApiError::Transport)?;
        Ok((parse_response(&bytes)?, request_id))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    Queued,
    InProgress,
    Completed,
    Failed,
    Incomplete,
    Cancelled,
}

impl Status {
    fn is_terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::InProgress)
    }
}

fn parse_response(bytes: &[u8]) -> Result<Value, ApiError> {
    serde_json::from_slice(bytes).map_err(|err| {
        ApiError::Transport(TransportError::Network(format!(
            "invalid background response body: {err}"
        )))
    })
}

fn response_id(response: &Value) -> &str {
    response.get("id").and_then(Value::as_str).unwrap_or("")
}

fn response_status(response: &Value) -> Option<Status> {
    match response.get("status")?.as_str()? {
        "queued" => Some(Status::Queued),
        "in_progress" => Some(Status::InProgress),
        "completed" => Some(Status::Completed),
        "failed" => Some(Status::Failed),
        "incomplete" => Some(Status::Incomplete),
        "cancelled" => Some(Status::Cancelled),
        _ => None,
    }
}

/// Replays a finished Response through the streaming event parser so both
/// transports produce identical events and errors.
fn terminal_events(status: Status, response: Value) -> Vec<Result<ResponseEvent, ApiError>> {
    let id = response_id(&response).to_owned();
    let mut events = vec![stream_event("response.created", &response)];
    let items = response
        .get("output")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("status").and_then(Value::as_str) != Some("incomplete"));
    if matches!(status, Status::Completed | Status::Incomplete) {
        events.extend(items.map(|item| {
            parse_stream_event(serde_json::json!({
                "type": "response.output_item.done",
                "item": item,
            }))
        }));
    }
    events.push(match status {
        Status::Completed => stream_event("response.completed", &response),
        Status::Incomplete => stream_event("response.incomplete", &response),
        Status::Failed => stream_event("response.failed", &response),
        Status::Cancelled => Err(ApiError::InvalidRequest {
            message: format!("Background response {id} was cancelled."),
        }),
        Status::Queued | Status::InProgress => {
            unreachable!("only terminal responses produce events")
        }
    });
    events
        .into_iter()
        .filter_map(Result::transpose)
        .map(|event| event.map_err(|err| without_retry(&id, err)))
        .collect()
}

fn stream_event(kind: &str, response: &Value) -> Result<Option<ResponseEvent>, ApiError> {
    parse_stream_event(serde_json::json!({ "type": kind, "response": response }))
}

fn parse_stream_event(event: Value) -> Result<Option<ResponseEvent>, ApiError> {
    let event = serde_json::from_value::<ResponsesStreamEvent>(event)
        .map_err(|err| ApiError::Stream(format!("invalid background response: {err}")))?;
    process_responses_event(event).map_err(ResponsesEventError::into_api_error)
}

/// Retrying a finished background response would submit the work again.
fn without_retry(id: &str, err: ApiError) -> ApiError {
    match err {
        ApiError::Retryable { .. }
        | ApiError::RateLimitExceeded { .. }
        | ApiError::ServerOverloaded { .. }
        | ApiError::PolicyCapacityUnavailable { .. }
        | ApiError::Stream(_)
        | ApiError::ContentFilter
        | ApiError::Transport(_)
        | ApiError::Api { .. } => ApiError::InvalidRequest {
            message: format!("Background response {id} failed: {err}"),
        },
        err => err,
    }
}

#[cfg(test)]
#[path = "background_tests.rs"]
mod tests;
