// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::future::poll_fn;
use std::sync::Arc;
use std::time::Duration;

use futures_util::Sink;
use futures_util::SinkExt;
use tokio::sync::Notify;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Error as TungsteniteError;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::super::bounded_queue::BoundedQueue;
use super::super::capacity_limits::CapacityLimits;
use super::super::close_action::CloseAction;
use super::super::close_request::CloseRequest;
use super::super::envelope::Envelope;
use super::super::peer_status::PeerStatus;
use super::super::ping_flush_event::PingFlushEvent;
use super::super::ping_flush_result::PingFlushResult;
use super::super::send_event::SendEvent;
use super::super::send_result::SendResult;
use super::super::session_failure::SessionFailure;
use super::super::writer_work::WriterWork;
use super::close::checked_deadline;
use super::close::finish_writer;
use super::close::timeout_flush_until;
use crate::error::WsErrorKind;
use crate::ws_message::WsMessage;

/// Writes queued messages and control frames, then waits for peer confirmation
/// when performing a local close handshake.
///
/// # Type Parameters
///
/// - `S`: Unpinned sink that writes WebSocket messages.
///
/// # Parameters
///
/// - `sink`: WebSocket sink used for application and control messages.
/// - `outbound`: Bounded queue supplying application messages.
/// - `close`: Receiver for local or slow-consumer shutdown requests.
/// - `peer_closed`: Receiver for the peer Close snapshot.
/// - `ping`: Notification that a Ping response should be flushed.
/// - `no_progress_timeout`: Limit for each pending write or flush operation.
/// - `close_timeout`: Limit for the close handshake.
/// - `capacity`: Frame and message limits for classifying write errors.
#[allow(clippy::too_many_arguments)]
pub(super) async fn write_loop<S>(
    mut sink: S,
    outbound: BoundedQueue,
    mut close: watch::Receiver<Option<CloseRequest>>,
    mut peer_closed: watch::Receiver<PeerStatus>,
    ping: Arc<Notify>,
    no_progress_timeout: Duration,
    close_timeout: Duration,
    capacity: CapacityLimits,
) -> Option<SessionFailure>
where
    S: Sink<Message, Error = TungsteniteError> + Unpin,
{
    let mut prefer_ping = true;
    loop {
        tokio::select! {
            biased;
            changed = peer_closed.changed() => {
                if changed.is_err() {
                    return finish_writer(&mut sink, CloseAction::PeerWatchEnded, &mut close, &mut peer_closed, close_timeout, capacity).await;
                }
                let status = *peer_closed.borrow();
                match status {
                    PeerStatus::Closed(_) => return finish_writer(&mut sink, CloseAction::PeerClosed, &mut close, &mut peer_closed, close_timeout, capacity).await,
                    PeerStatus::Failed(_) => return finish_writer(&mut sink, CloseAction::ReaderFailed, &mut close, &mut peer_closed, close_timeout, capacity).await,
                    PeerStatus::Open => {}
                }
            }
            changed = close.changed() => {
                if changed.is_err() { return Some(WsErrorKind::Internal.into()); }
                let request = *close.borrow();
                match request {
                    Some(CloseRequest::Local) => {
                        return finish_writer(
                            &mut sink,
                            CloseAction::Local,
                            &mut close,
                            &mut peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await;
                    }
                    Some(CloseRequest::SlowConsumer) => {
                        return finish_writer(
                            &mut sink,
                            CloseAction::SlowConsumer,
                            &mut close,
                            &mut peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await;
                    }
                    Some(CloseRequest::ProtocolError) => {
                        return finish_writer(
                            &mut sink,
                            CloseAction::ProtocolError,
                            &mut close,
                            &mut peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await;
                    }
                    None => {}
                }
            }
            work = select_writer_work(&outbound, &ping, prefer_ping) => {
                match work {
                    WriterWork::Ping => {
                        let deadline = match checked_deadline(no_progress_timeout) {
                            Ok(deadline) => deadline,
                            Err(kind) => return Some(kind.into()),
                        };
                        match ping_flush_until(
                            &mut sink,
                            deadline,
                            &mut close,
                            &mut peer_closed,
                            capacity,
                        )
                        .await
                        {
                            PingFlushResult::Flushed { error: Some(kind) } => return Some(kind),
                            PingFlushResult::Flushed { error: None } => {
                                prefer_ping = false;
                            }
                            PingFlushResult::CloseChanged { request: None } => {}
                            PingFlushResult::PeerClosed => {
                                if matches!(*peer_closed.borrow(), PeerStatus::Failed(_)) {
                                    return finish_writer(&mut sink, CloseAction::ReaderFailed, &mut close, &mut peer_closed, close_timeout, capacity).await;
                                }
                                if matches!(*peer_closed.borrow(), PeerStatus::Open) {
                                    return finish_writer(&mut sink, CloseAction::PeerWatchEnded, &mut close, &mut peer_closed, close_timeout, capacity).await;
                                }
                                return finish_writer(
                                    &mut sink,
                                    CloseAction::PeerClosed,
                                    &mut close,
                                    &mut peer_closed,
                                    close_timeout,
                                    capacity,
                                )
                                .await;
                            }
                            PingFlushResult::CloseChanged {
                                request: Some(CloseRequest::Local),
                            } => {
                                return finish_writer(
                                    &mut sink,
                                    CloseAction::Local,
                                    &mut close,
                                    &mut peer_closed,
                                    close_timeout,
                                    capacity,
                                )
                                .await;
                            }
                            PingFlushResult::CloseChanged {
                                request: Some(CloseRequest::SlowConsumer),
                            } => {
                                return finish_writer(
                                    &mut sink,
                                    CloseAction::SlowConsumer,
                                    &mut close,
                                    &mut peer_closed,
                                    close_timeout,
                                    capacity,
                                )
                                .await;
                            }
                            PingFlushResult::CloseChanged {
                                request: Some(CloseRequest::ProtocolError),
                            } => {
                                return finish_writer(
                                    &mut sink,
                                    CloseAction::ProtocolError,
                                    &mut close,
                                    &mut peer_closed,
                                    close_timeout,
                                    capacity,
                                )
                                .await;
                            }
                            PingFlushResult::CloseWatchClosed => {
                                return Some(WsErrorKind::Internal.into());
                            }
                        }
                    }
                    WriterWork::Outgoing(outgoing) => {
                        let Some(envelope) = outgoing else {
                            // Queue closure without a close request or peer Close is
                            // an impossible lifecycle transition.
                            return Some(WsErrorKind::Internal.into());
                        };
                        prefer_ping = true;
                        match send_envelope(
                            &mut sink,
                            envelope,
                            &mut close,
                            &mut peer_closed,
                            &ping,
                            no_progress_timeout,
                            close_timeout,
                            capacity,
                        )
                        .await
                        {
                            SendResult::Sent => {}
                            SendResult::Exit(kind) => return kind,
                        }
                    }
                }
            }
        }
    }
}

/// Selects Ping or outbound work with alternating priority when both are
/// ready. Lifecycle watches remain in the caller's higher-priority select.
///
/// # Parameters
///
/// - `outbound`: Queue to poll for the next admitted application message.
/// - `ping`: Notification source for pending Ping responses.
/// - `prefer_ping`: Whether Ping or outbound work wins when both are ready.
pub(super) async fn select_writer_work(outbound: &BoundedQueue, ping: &Notify, prefer_ping: bool) -> WriterWork {
    if prefer_ping {
        tokio::select! {
            biased;
            _ = ping.notified() => WriterWork::Ping,
            outgoing = outbound.pop() => WriterWork::Outgoing(outgoing),
        }
    } else {
        tokio::select! {
            biased;
            outgoing = outbound.pop() => WriterWork::Outgoing(outgoing),
            _ = ping.notified() => WriterWork::Ping,
        }
    }
}

/// Sends one dequeued message while observing close and peer-control signals.
/// Dropping the envelope releases its reserved queue capacity.
///
/// # Type Parameters
///
/// - `S`: Unpinned sink that writes WebSocket messages.
///
/// # Parameters
///
/// - `sink`: WebSocket sink used to send the queued message and controls.
/// - `envelope`: Message and reservation removed from the outbound queue.
/// - `close`: Receiver for local or slow-consumer shutdown requests.
/// - `peer_closed`: Receiver for the peer Close snapshot.
/// - `ping`: Notification that a Ping response should be flushed.
/// - `no_progress_timeout`: Deadline duration for sending the message.
/// - `close_timeout`: Limit for a close handshake that interrupts the send.
/// - `capacity`: Frame and message limits for classifying write errors.
#[allow(clippy::too_many_arguments)]
pub(super) async fn send_envelope<S>(
    sink: &mut S,
    envelope: Envelope,
    close: &mut watch::Receiver<Option<CloseRequest>>,
    peer_closed: &mut watch::Receiver<PeerStatus>,
    ping: &Notify,
    no_progress_timeout: Duration,
    close_timeout: Duration,
    capacity: CapacityLimits,
) -> SendResult
where
    S: Sink<Message, Error = TungsteniteError> + Unpin,
{
    let Envelope { item, _reservation } = envelope;
    let mut message = Some(match item {
        WsMessage::Text(text) => Message::Text(text.into()),
        WsMessage::Binary(bytes) => Message::Binary(bytes),
    });
    let mut started = false;
    let mut prefer_progress = true;
    let deadline = match checked_deadline(no_progress_timeout) {
        Ok(deadline) => deadline,
        Err(kind) => return SendResult::Exit(Some(kind.into())),
    };

    loop {
        let event = tokio::select! {
            biased;
            changed = peer_closed.changed() => {
                if changed.is_err() || !matches!(*peer_closed.borrow(), PeerStatus::Open) {
                    SendEvent::PeerClosed
                } else {
                    continue;
                }
            }
            changed = close.changed() => {
                if changed.is_err() {
                    SendEvent::Close(None)
                } else {
                    SendEvent::Close(*close.borrow())
                }
            }
            event = select_send_progress(sink, ping, deadline, started, prefer_progress) => event,
        };

        match event {
            SendEvent::PeerClosed => {
                if matches!(*peer_closed.borrow(), PeerStatus::Failed(_)) {
                    return SendResult::Exit(
                        finish_writer(
                            sink,
                            CloseAction::ReaderFailed,
                            close,
                            peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await,
                    );
                }
                if matches!(*peer_closed.borrow(), PeerStatus::Closed(_)) {
                    return SendResult::Exit(
                        finish_writer(
                            sink,
                            CloseAction::PeerClosed,
                            close,
                            peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await,
                    );
                }
                return SendResult::Exit(
                    finish_writer(
                        sink,
                        CloseAction::PeerWatchEnded,
                        close,
                        peer_closed,
                        close_timeout,
                        capacity,
                    )
                    .await,
                );
            }
            SendEvent::Close(Some(CloseRequest::Local)) | SendEvent::Close(None) => {
                return SendResult::Exit(
                    finish_writer(sink, CloseAction::Local, close, peer_closed, close_timeout, capacity).await,
                );
            }
            SendEvent::Close(Some(CloseRequest::SlowConsumer)) => {
                return SendResult::Exit(
                    finish_writer(
                        sink,
                        CloseAction::SlowConsumer,
                        close,
                        peer_closed,
                        close_timeout,
                        capacity,
                    )
                    .await,
                );
            }
            SendEvent::Close(Some(CloseRequest::ProtocolError)) => {
                return SendResult::Exit(
                    finish_writer(
                        sink,
                        CloseAction::ProtocolError,
                        close,
                        peer_closed,
                        close_timeout,
                        capacity,
                    )
                    .await,
                );
            }
            SendEvent::Ping => match ping_flush_until(sink, deadline, close, peer_closed, capacity).await {
                PingFlushResult::Flushed { error: Some(kind) } => {
                    return SendResult::Exit(Some(kind));
                }
                PingFlushResult::Flushed { error: None } => {
                    prefer_progress = true;
                    if started {
                        return SendResult::Sent;
                    }
                }
                PingFlushResult::PeerClosed => {
                    if matches!(*peer_closed.borrow(), PeerStatus::Failed(_)) {
                        return SendResult::Exit(
                            finish_writer(
                                sink,
                                CloseAction::ReaderFailed,
                                close,
                                peer_closed,
                                close_timeout,
                                capacity,
                            )
                            .await,
                        );
                    }
                    if matches!(*peer_closed.borrow(), PeerStatus::Open) {
                        return SendResult::Exit(
                            finish_writer(
                                sink,
                                CloseAction::PeerWatchEnded,
                                close,
                                peer_closed,
                                close_timeout,
                                capacity,
                            )
                            .await,
                        );
                    }
                    return SendResult::Exit(
                        finish_writer(
                            sink,
                            CloseAction::PeerClosed,
                            close,
                            peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await,
                    );
                }
                PingFlushResult::CloseChanged {
                    request: Some(CloseRequest::Local),
                }
                | PingFlushResult::CloseChanged { request: None }
                | PingFlushResult::CloseWatchClosed => {
                    return SendResult::Exit(
                        finish_writer(sink, CloseAction::Local, close, peer_closed, close_timeout, capacity).await,
                    );
                }
                PingFlushResult::CloseChanged {
                    request: Some(CloseRequest::SlowConsumer),
                } => {
                    return SendResult::Exit(
                        finish_writer(
                            sink,
                            CloseAction::SlowConsumer,
                            close,
                            peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await,
                    );
                }
                PingFlushResult::CloseChanged {
                    request: Some(CloseRequest::ProtocolError),
                } => {
                    return SendResult::Exit(
                        finish_writer(
                            sink,
                            CloseAction::ProtocolError,
                            close,
                            peer_closed,
                            close_timeout,
                            capacity,
                        )
                        .await,
                    );
                }
            },
            SendEvent::Progress(Err(_)) => {
                return SendResult::Exit(Some(WsErrorKind::Timeout.into()));
            }
            SendEvent::Progress(Ok(Err(error))) => {
                return SendResult::Exit(Some(SessionFailure::from_tungstenite(&error, capacity)));
            }
            SendEvent::Progress(Ok(Ok(()))) if started => return SendResult::Sent,
            SendEvent::Progress(Ok(Ok(()))) => {
                if let Err(error) = sink.start_send_unpin(message.take().expect("message not yet sent")) {
                    return SendResult::Exit(Some(SessionFailure::from_tungstenite(&error, capacity)));
                }
                started = true;
                prefer_progress = false;
            }
        }
    }
}

/// Chooses the next sink progress or Ping poll, alternating only their order.
///
/// # Type Parameters
///
/// - `S`: Unpinned sink that writes WebSocket messages.
///
/// # Parameters
///
/// - `sink`: Sink whose readiness or pending flush is polled.
/// - `ping`: Notification source that can interrupt sink progress.
/// - `deadline`: Absolute instant bounding the sink poll.
/// - `started`: Whether the message has been submitted and needs flushing.
/// - `prefer_progress`: Whether sink progress wins when both branches are
///   ready.
pub(super) async fn select_send_progress<S>(
    sink: &mut S,
    ping: &Notify,
    deadline: Instant,
    started: bool,
    prefer_progress: bool,
) -> SendEvent
where
    S: Sink<Message, Error = TungsteniteError> + Unpin,
{
    if prefer_progress {
        tokio::select! {
            biased;
            result = tokio::time::timeout_at(deadline, poll_fn(|context| {
                if started { sink.poll_flush_unpin(context) } else { sink.poll_ready_unpin(context) }
            })) => SendEvent::Progress(result),
            _ = ping.notified() => SendEvent::Ping,
        }
    } else {
        tokio::select! {
            biased;
            _ = ping.notified() => SendEvent::Ping,
            result = tokio::time::timeout_at(deadline, poll_fn(|context| {
                if started { sink.poll_flush_unpin(context) } else { sink.poll_ready_unpin(context) }
            })) => SendEvent::Progress(result),
        }
    }
}

/// Flushes Ping output until its existing deadline while keeping close signals
/// live.
///
/// # Type Parameters
///
/// - `S`: Unpinned sink that writes WebSocket messages.
///
/// # Parameters
///
/// - `sink`: Sink whose pending Ping output is flushed.
/// - `deadline`: Existing absolute instant bounding the flush.
/// - `close`: Receiver for local or slow-consumer shutdown requests.
/// - `peer_closed`: Receiver for peer Close updates.
/// - `capacity`: Frame and message limits for classifying write errors.
pub(super) async fn ping_flush_until<S>(
    sink: &mut S,
    deadline: Instant,
    close: &mut watch::Receiver<Option<CloseRequest>>,
    peer_closed: &mut watch::Receiver<PeerStatus>,
    capacity: CapacityLimits,
) -> PingFlushResult
where
    S: Sink<Message, Error = TungsteniteError> + Unpin,
{
    loop {
        let event = tokio::select! {
            biased;
            changed = peer_closed.changed() => {
                if changed.is_err() || !matches!(*peer_closed.borrow(), PeerStatus::Open) {
                    PingFlushEvent::PeerClosed
                } else {
                    PingFlushEvent::PeerUpdated
                }
            }
            changed = close.changed() => {
                if changed.is_err() {
                    PingFlushEvent::CloseWatchClosed
                } else {
                    PingFlushEvent::CloseChanged {
                        request: *close.borrow(),
                    }
                }
            }
            result = timeout_flush_until(sink, deadline, capacity) => {
                PingFlushEvent::Flushed { error: result }
            }
        };
        match event {
            PingFlushEvent::PeerClosed => return PingFlushResult::PeerClosed,
            PingFlushEvent::PeerUpdated => continue,
            PingFlushEvent::CloseChanged { request } => {
                return PingFlushResult::CloseChanged { request };
            }
            PingFlushEvent::CloseWatchClosed => return PingFlushResult::CloseWatchClosed,
            PingFlushEvent::Flushed { error } => return PingFlushResult::Flushed { error },
        }
    }
}
