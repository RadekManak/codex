//! Responses API background mode: submit without streaming, poll until the
//! response finishes, then deliver it as the stream events Codex already consumes.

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
use codex_protocol::background::BackgroundStatus;
use codex_protocol::background::BackgroundWindow;
use codex_protocol::config_types::SERVICE_TIER_DEFAULT_REQUEST_VALUE;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[cfg(not(test))]
const FIRST_POLL: Duration = Duration::from_secs(2);
#[cfg(test)]
const FIRST_POLL: Duration = Duration::from_millis(10);
const MAX_POLL: Duration = Duration::from_secs(60);

/// Receives every change to a background response the request owns.
pub type BackgroundObserver = Arc<dyn Fn(BackgroundUpdate) -> BoxFuture<'static, ()> + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackgroundUpdate {
    /// The response was submitted or polled.
    Status(PendingResponse),
    /// The request is done with the response: delivered, failed or cancelled.
    /// Not sent when the request detaches and leaves the response running.
    Released { id: String },
}

/// Per-request background settings chosen by the thread.
#[derive(Clone)]
pub struct BackgroundRequest {
    pub window: BackgroundWindow,
    /// Follow-ups that reuse this ID get queue priority.
    pub continuation_id: String,
    /// Once cancelled, dropping the stream leaves the response running for a
    /// later process to collect. Otherwise dropping the stream cancels it.
    pub detach: CancellationToken,
    pub observer: Option<BackgroundObserver>,
    /// A response submitted earlier, possibly by another process, to poll instead of
    /// submitting the request. The request is still encoded for an expiry resubmit.
    pub existing: Option<PendingResponse>,
}

/// A submitted background response that has not been delivered yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingResponse {
    pub id: String,
    pub window: BackgroundWindow,
    pub submitted_at: SystemTime,
    pub status: BackgroundStatus,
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

struct Submitted {
    pending: PendingResponse,
    response: Value,
    request_id: Option<String>,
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
        let (tx_event, rx_event) = mpsc::channel(16);
        let (tx_started, rx_started) = oneshot::channel();
        let poller = Poller {
            client: self,
            submission,
            window: background.window,
            detach: background.detach,
            observer: background.observer,
            tx_event,
        };
        // The submission runs in the poller task so a response created while this
        // future is dropped is still owned, and cancelled unless detached.
        tokio::spawn(poller.start(background.existing, tx_started));
        let upstream_request_id = rx_started.await.map_err(|_| {
            ApiError::Stream("background submission stopped unexpectedly".to_string())
        })??;
        Ok(ResponseStream {
            routing_affinity: None,
            rx_event,
            upstream_request_id,
            interrupt: None,
        })
    }

    async fn submit(
        &self,
        submission: &Submission,
        window: BackgroundWindow,
    ) -> Result<Submitted, ApiError> {
        let submitted_at = SystemTime::now();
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
        let response = parse_response(&bytes)?;
        let id = response_id(&response).to_owned();
        let status = response_status(&response).ok_or_else(|| unknown_status(&response))?;
        Ok(Submitted {
            pending: PendingResponse {
                id,
                window,
                submitted_at,
                status,
            },
            response,
            request_id,
        })
    }
}

/// Owns a submitted response until it finishes or its stream is dropped.
struct Poller<T: HttpTransport> {
    client: ResponsesClient<T>,
    submission: Submission,
    window: BackgroundWindow,
    detach: CancellationToken,
    observer: Option<BackgroundObserver>,
    tx_event: mpsc::Sender<Result<ResponseEvent, ApiError>>,
}

/// How the poller let go of its response.
enum Outcome {
    /// Names the last response submitted, which an expiry resubmit replaces.
    Released(String),
    Detached,
}

impl<T: HttpTransport + 'static> Poller<T> {
    async fn start(
        self,
        existing: Option<PendingResponse>,
        started: oneshot::Sender<Result<Option<String>, ApiError>>,
    ) {
        let (pending, response) = match existing {
            Some(pending) => {
                let _ = started.send(Ok(None));
                (pending, Value::Null)
            }
            None => match self.client.submit(&self.submission, self.window).await {
                Ok(submitted) => {
                    let _ = started.send(Ok(submitted.request_id));
                    (submitted.pending, submitted.response)
                }
                Err(err) => {
                    let _ = started.send(Err(err));
                    return;
                }
            },
        };
        if let Outcome::Released(id) = self.run(pending, response).await {
            self.update(BackgroundUpdate::Released { id }).await;
        }
    }

    async fn run(&self, mut pending: PendingResponse, mut response: Value) -> Outcome {
        let mut delay = FIRST_POLL;
        let mut resubmitted = false;
        let mut refreshed_auth = false;
        self.notify(&pending).await;
        while !pending.status.is_terminal() {
            let fetched = tokio::select! {
                biased;
                () = self.tx_event.closed() => return self.abandon(&pending.id).await,
                fetched = self.fetch(&pending.id, delay) => fetched,
            };
            delay = (delay * 2).min(MAX_POLL);
            let failure = match fetched {
                Ok(next) => match response_status(&next) {
                    Some(status) => {
                        refreshed_auth = false;
                        pending.status = status;
                        response = next;
                        self.notify(&pending).await;
                        continue;
                    }
                    None => unknown_status(&next),
                },
                Err(err) if is_transient(&err) => continue,
                Err(err) if is_unauthorized(&err) && !refreshed_auth => {
                    refreshed_auth = true;
                    if self.refresh_auth().await {
                        continue;
                    }
                    err
                }
                Err(err) if is_expired(&err) && !resubmitted => {
                    resubmitted = true;
                    match self.client.submit(&self.submission, pending.window).await {
                        Ok(submitted) => {
                            pending = submitted.pending;
                            response = submitted.response;
                            delay = FIRST_POLL;
                            self.notify(&pending).await;
                            continue;
                        }
                        Err(err) => err,
                    }
                }
                Err(err) => err,
            };
            let _ = self
                .tx_event
                .send(Err(without_retry(&pending.id, failure)))
                .await;
            return Outcome::Released(pending.id);
        }
        for event in terminal_events(pending.status, response) {
            if self.tx_event.send(event).await.is_err() {
                break;
            }
        }
        Outcome::Released(pending.id)
    }

    async fn notify(&self, pending: &PendingResponse) {
        self.update(BackgroundUpdate::Status(pending.clone())).await;
    }

    async fn update(&self, update: BackgroundUpdate) {
        if let Some(observer) = &self.observer {
            observer(update).await;
        }
    }

    /// Long polls outlive access tokens; refresh once per rejection streak.
    async fn refresh_auth(&self) -> bool {
        let auth = self.client.session.auth();
        let rejected = auth.to_auth_headers().unwrap_or_default();
        auth.refresh_after_unauthorized(rejected).await
    }

    async fn fetch(&self, id: &str, delay: Duration) -> Result<Value, ApiError> {
        tokio::time::sleep(delay).await;
        let response = self
            .client
            .session
            .execute(
                Method::GET,
                &format!("/responses/{id}"),
                self.submission.headers.clone(),
                /*body*/ None,
            )
            .await?;
        parse_response(&response.body)
    }

    /// The turn no longer wants the response, unless the process is detaching from it.
    async fn abandon(&self, id: &str) -> Outcome {
        if self.detach.is_cancelled() {
            return Outcome::Detached;
        }
        if let Err(err) = self
            .client
            .session
            .execute(
                Method::POST,
                &format!("/responses/{id}/cancel"),
                self.submission.headers.clone(),
                /*body*/ None,
            )
            .await
        {
            tracing::warn!("failed to cancel background response {id}: {err}");
        }
        Outcome::Released(id.to_owned())
    }
}

/// Polling outlives brief outages; there is no client deadline.
fn is_transient(err: &ApiError) -> bool {
    match err {
        ApiError::Transport(TransportError::Http { status, .. }) => {
            status.is_server_error()
                || *status == StatusCode::TOO_MANY_REQUESTS
                || *status == StatusCode::REQUEST_TIMEOUT
        }
        ApiError::Transport(
            TransportError::Timeout
            | TransportError::Connection(_)
            | TransportError::Network(_)
            | TransportError::RetryLimit,
        ) => true,
        _ => false,
    }
}

fn is_unauthorized(err: &ApiError) -> bool {
    matches!(
        err,
        ApiError::Transport(TransportError::Http { status, .. }) if *status == StatusCode::UNAUTHORIZED
    )
}

/// The stored response is gone, so the request has to be submitted again.
fn is_expired(err: &ApiError) -> bool {
    matches!(
        err,
        ApiError::Transport(TransportError::Http { status, .. }) if *status == StatusCode::NOT_FOUND
    )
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

fn response_status(response: &Value) -> Option<BackgroundStatus> {
    serde_json::from_value(response.get("status")?.clone()).ok()
}

fn unknown_status(response: &Value) -> ApiError {
    ApiError::InvalidRequest {
        message: format!(
            "Background response {} has unknown status {}.",
            response_id(response),
            response.get("status").unwrap_or(&Value::Null)
        ),
    }
}

/// Replays a finished Response through the streaming event parser so both
/// transports produce identical events and errors.
fn terminal_events(
    status: BackgroundStatus,
    response: Value,
) -> Vec<Result<ResponseEvent, ApiError>> {
    let id = response_id(&response).to_owned();
    let mut events = vec![stream_event("response.created", &response)];
    let items = response
        .get("output")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("status").and_then(Value::as_str) != Some("incomplete"));
    if matches!(
        status,
        BackgroundStatus::Completed | BackgroundStatus::Incomplete
    ) {
        events.extend(items.map(|item| {
            parse_stream_event(serde_json::json!({
                "type": "response.output_item.done",
                "item": item,
            }))
        }));
    }
    events.push(match status {
        BackgroundStatus::Completed => stream_event("response.completed", &response),
        BackgroundStatus::Incomplete => stream_event("response.incomplete", &response),
        BackgroundStatus::Failed => stream_event("response.failed", &response),
        BackgroundStatus::Cancelled => Err(ApiError::InvalidRequest {
            message: format!("Background response {id} was cancelled."),
        }),
        BackgroundStatus::Queued | BackgroundStatus::InProgress => {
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

/// Retrying a submitted background response would submit the work again.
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
