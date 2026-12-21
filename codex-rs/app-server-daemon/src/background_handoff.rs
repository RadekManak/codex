//! Hands threads waiting on Responses background responses to the managed daemon.
//!
//! A process that is not the daemon leaves such responses running when it exits. It starts the
//! daemon if needed and asks it to resume each thread, so the daemon collects the response and
//! finishes the turn. A daemon that was just started also finds the threads through their markers.

use crate::client;
use anyhow::Context;
use anyhow::Result;
use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_protocol::JSONRPCNotification;
use codex_app_server_protocol::JSONRPCRequest;
use codex_app_server_protocol::RequestId;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use tokio::time::timeout;

/// Starts the daemon if needed and asks it to resume `thread_ids`.
pub async fn hand_off_background_threads(thread_ids: &[String]) -> Result<()> {
    let output = crate::start_with_features(&BTreeMap::new()).await?;
    let mut websocket = client::connect(&output.socket_path).await?;
    client::initialize(&mut websocket, /*experimental_api*/ true).await?;
    client::send_message(
        &mut websocket,
        &JSONRPCMessage::Notification(JSONRPCNotification {
            method: "initialized".to_string(),
            params: None,
        }),
    )
    .await?;
    let mut waiting = BTreeSet::new();
    for (index, thread_id) in thread_ids.iter().enumerate() {
        let id = RequestId::Integer(i64::try_from(index).unwrap_or(i64::MAX).saturating_add(2));
        client::send_message(
            &mut websocket,
            &JSONRPCMessage::Request(JSONRPCRequest {
                id: id.clone(),
                method: "thread/resume".to_string(),
                params: Some(serde_json::json!({
                    "threadId": thread_id,
                    "excludeTurns": true,
                })),
                trace: None,
            }),
        )
        .await?;
        waiting.insert(id);
    }
    while !waiting.is_empty() {
        let message = timeout(
            client::CONTROL_SOCKET_RESPONSE_TIMEOUT * 5,
            client::read_message(&mut websocket),
        )
        .await
        .context("timed out waiting for the daemon to resume background threads")??;
        match message {
            JSONRPCMessage::Response(response) => {
                waiting.remove(&response.id);
            }
            JSONRPCMessage::Error(error) => {
                tracing::warn!(
                    "daemon could not resume a background thread: {}",
                    error.error.message
                );
                waiting.remove(&error.id);
            }
            JSONRPCMessage::Request(_) | JSONRPCMessage::Notification(_) => {}
        }
    }
    websocket.close(None).await.ok();
    Ok(())
}
