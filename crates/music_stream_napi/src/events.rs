use std::collections::VecDeque;
use std::sync::Arc;

use napi::bindgen_prelude::Status;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use parking_lot::{Mutex, RwLock};

use music_stream::{RtcpNetworkQualityLevel, SourceRole, StreamEvent};

use crate::types::{StreamEventOutput, StreamStatusOutput};

pub(crate) type EventCallback =
    Arc<ThreadsafeFunction<StreamEventOutput, (), StreamEventOutput, Status, false, true, 1024>>;

pub(crate) type EventWakeupCallback = Arc<ThreadsafeFunction<(), (), (), Status, false, true, 64>>;

#[derive(Clone, Debug, Default)]
pub(crate) struct EventQueue {
    state: Arc<Mutex<EventQueueState>>,
}

#[derive(Debug, Default)]
struct EventQueueState {
    events: VecDeque<QueuedStreamEvent>,
    next_sequence: u64,
    wakeup_pending: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct QueuedStreamEvent {
    sequence: u64,
    event: StreamEvent,
}

impl EventQueue {
    pub(crate) fn publish(
        &self,
        callback: &Arc<RwLock<Option<EventCallback>>>,
        wakeup_callback: &Arc<RwLock<Option<EventWakeupCallback>>>,
        event: StreamEvent,
    ) {
        self.publish_with_wakeup(
            callback,
            || {
                wakeup_callback.read().as_ref().is_some_and(|wakeup| {
                    wakeup.call((), ThreadsafeFunctionCallMode::NonBlocking) == Status::Ok
                })
            },
            event,
        );
    }

    fn publish_with_wakeup<F>(
        &self,
        callback: &Arc<RwLock<Option<EventCallback>>>,
        notify_wakeup: F,
        event: StreamEvent,
    ) where
        F: FnOnce() -> bool,
    {
        // Keep sequence allocation, compensation-queue insertion, and TSFN enqueue in one
        // publication order. Stream runtimes may publish concurrently, so an atomic sequence
        // allocated before taking the queue lock could otherwise let sequence N+1 become visible
        // before sequence N in either delivery path.
        let mut state = self.state.lock();
        state.next_sequence = state.next_sequence.saturating_add(1);
        let queued = QueuedStreamEvent {
            sequence: state.next_sequence,
            event,
        };

        // Coalesce only an adjacent projection. Removing an older state across a demand or
        // failure event would move the replacement behind that event and invert the actor's
        // fact-before-request ordering.
        if state
            .events
            .back()
            .is_some_and(|existing| coalesces(&existing.event, &queued.event))
        {
            state.events.pop_back();
        }
        if state.events.len() == 4_096 {
            let removable = state
                .events
                .iter()
                .position(|queued| {
                    matches!(
                        queued.event,
                        StreamEvent::StateChanged { .. }
                            | StreamEvent::NetworkQualityChanged { .. }
                    )
                })
                .unwrap_or(0);
            state.events.remove(removable);
        }
        state.events.push_back(queued.clone());

        if let Some(callback) = callback.read().as_ref() {
            let _ = callback.call(
                event_output(queued),
                ThreadsafeFunctionCallMode::NonBlocking,
            );
        }

        if !state.wakeup_pending && notify_wakeup() {
            state.wakeup_pending = true;
        }
    }

    pub(crate) fn notify_pending_wakeup(
        &self,
        wakeup_callback: &Arc<RwLock<Option<EventWakeupCallback>>>,
    ) {
        self.notify_pending_wakeup_with(|| {
            wakeup_callback.read().as_ref().is_some_and(|wakeup| {
                wakeup.call((), ThreadsafeFunctionCallMode::NonBlocking) == Status::Ok
            })
        });
    }

    fn notify_pending_wakeup_with<F>(&self, notify_wakeup: F)
    where
        F: FnOnce() -> bool,
    {
        let mut state = self.state.lock();
        state.wakeup_pending = false;
        if !state.events.is_empty() && notify_wakeup() {
            state.wakeup_pending = true;
        }
    }

    pub(crate) fn drain(&self, stream_id: Option<&str>) -> Vec<QueuedStreamEvent> {
        let mut state = self.state.lock();
        state.wakeup_pending = false;
        let Some(stream_id) = stream_id else {
            return std::mem::take(&mut state.events).into();
        };
        let (drained, kept): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut state.events)
            .into_iter()
            .partition(|queued| belongs_to(&queued.event, stream_id));
        state.events = kept;
        drained.into()
    }

    pub(crate) fn clear(&self) {
        let mut state = self.state.lock();
        state.events.clear();
        state.wakeup_pending = false;
    }
}

fn coalesces(existing: &StreamEvent, incoming: &StreamEvent) -> bool {
    match (existing, incoming) {
        (
            StreamEvent::StateChanged { status: left },
            StreamEvent::StateChanged { status: right },
        ) => left.stream_id == right.stream_id,
        (
            StreamEvent::NetworkQualityChanged {
                stream_id: left, ..
            },
            StreamEvent::NetworkQualityChanged {
                stream_id: right, ..
            },
        ) => left == right,
        _ => false,
    }
}

pub(crate) fn event_output(queued: QueuedStreamEvent) -> StreamEventOutput {
    let sequence = i64::try_from(queued.sequence).unwrap_or(i64::MAX);
    match queued.event {
        StreamEvent::StreamStarted { stream_id } => base(sequence, "streamStarted", stream_id),
        StreamEvent::StreamStopped { stream_id } => base(sequence, "streamStopped", stream_id),
        StreamEvent::StateChanged { status } => StreamEventOutput {
            sequence,
            r#type: "stateChanged".to_owned(),
            stream_id: Some(status.stream_id.clone()),
            status: Some(StreamStatusOutput::from(*status)),
            ..empty()
        },
        StreamEvent::NextNeeded { stream_id } => base(sequence, "nextNeeded", stream_id),
        StreamEvent::SourceRefreshNeeded {
            stream_id,
            attempt_id,
            track_id,
            source_role,
            generation,
        } => StreamEventOutput {
            sequence,
            r#type: "sourceRefreshNeeded".to_owned(),
            stream_id: Some(stream_id),
            attempt_id: Some(attempt_id),
            track_id: Some(track_id),
            source_role: Some(
                match source_role {
                    SourceRole::Current => "current",
                    SourceRole::Next => "next",
                }
                .to_owned(),
            ),
            generation: Some(i64::try_from(generation).unwrap_or(i64::MAX)),
            ..empty()
        },
        StreamEvent::NetworkQualityChanged {
            stream_id,
            quality,
            snapshot,
        } => StreamEventOutput {
            sequence,
            r#type: "networkQualityChanged".to_owned(),
            stream_id: Some(stream_id),
            quality: Some(
                match quality {
                    RtcpNetworkQualityLevel::Good => "good",
                    RtcpNetworkQualityLevel::Degraded => "degraded",
                    RtcpNetworkQualityLevel::Poor => "poor",
                }
                .to_owned(),
            ),
            quality_samples: Some(snapshot.samples.try_into().unwrap_or(u32::MAX)),
            latest_loss_percent: Some(snapshot.latest_loss_percent),
            average_loss_percent: Some(snapshot.average_loss_percent),
            max_loss_percent: Some(snapshot.max_loss_percent),
            average_jitter_ms: Some(snapshot.average_jitter_micros as f64 / 1_000.0),
            max_jitter_ms: Some(snapshot.max_jitter_micros as f64 / 1_000.0),
            average_round_trip_time_ms: snapshot
                .average_round_trip_time_micros
                .map(|v| v as f64 / 1_000.0),
            max_round_trip_time_ms: snapshot
                .max_round_trip_time_micros
                .map(|v| v as f64 / 1_000.0),
            ..empty()
        },
        StreamEvent::AttemptFailed {
            stream_id,
            attempt_id,
            track_id,
            source_role,
            generation,
            code,
            message,
        } => StreamEventOutput {
            sequence,
            r#type: "attemptFailed".to_owned(),
            stream_id: Some(stream_id),
            attempt_id: Some(attempt_id),
            track_id: Some(track_id),
            source_role: Some(
                match source_role {
                    SourceRole::Current => "current",
                    SourceRole::Next => "next",
                }
                .to_owned(),
            ),
            generation: Some(i64::try_from(generation).unwrap_or(i64::MAX)),
            code: Some(code.as_str().to_owned()),
            message: Some(message),
            ..empty()
        },
        StreamEvent::Error {
            stream_id,
            code,
            message,
        } => StreamEventOutput {
            sequence,
            r#type: "error".to_owned(),
            stream_id: Some(stream_id),
            code: Some(code.as_str().to_owned()),
            message: Some(message),
            ..empty()
        },
    }
}

fn belongs_to(event: &StreamEvent, stream_id: &str) -> bool {
    match event {
        StreamEvent::StateChanged { status } => status.stream_id == stream_id,
        StreamEvent::StreamStarted { stream_id: id }
        | StreamEvent::StreamStopped { stream_id: id }
        | StreamEvent::NextNeeded { stream_id: id }
        | StreamEvent::SourceRefreshNeeded { stream_id: id, .. }
        | StreamEvent::NetworkQualityChanged { stream_id: id, .. }
        | StreamEvent::AttemptFailed { stream_id: id, .. }
        | StreamEvent::Error { stream_id: id, .. } => id == stream_id,
    }
}

fn base(sequence: i64, kind: &str, stream_id: String) -> StreamEventOutput {
    StreamEventOutput {
        sequence,
        r#type: kind.to_owned(),
        stream_id: Some(stream_id),
        ..empty()
    }
}

fn empty() -> StreamEventOutput {
    StreamEventOutput {
        sequence: 0,
        r#type: String::new(),
        stream_id: None,
        track_id: None,
        attempt_id: None,
        generation: None,
        source_role: None,
        quality: None,
        quality_samples: None,
        latest_loss_percent: None,
        average_loss_percent: None,
        max_loss_percent: None,
        average_jitter_ms: None,
        max_jitter_ms: None,
        average_round_trip_time_ms: None,
        max_round_trip_time_ms: None,
        code: None,
        message: None,
        status: None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn concurrent_publish_is_drained_in_global_sequence_order() {
        const PUBLISHERS: usize = 8;
        const EVENTS_PER_PUBLISHER: usize = 512;

        let queue = EventQueue::default();
        let callback = Arc::new(RwLock::new(None));
        let wakeup_callback = Arc::new(RwLock::new(None));
        let start = Arc::new(std::sync::Barrier::new(PUBLISHERS));
        let mut publishers = Vec::new();
        for publisher in 0..PUBLISHERS {
            let queue = queue.clone();
            let callback = Arc::clone(&callback);
            let wakeup_callback = Arc::clone(&wakeup_callback);
            let start = Arc::clone(&start);
            publishers.push(std::thread::spawn(move || {
                start.wait();
                for event in 0..EVENTS_PER_PUBLISHER {
                    queue.publish(
                        &callback,
                        &wakeup_callback,
                        StreamEvent::StreamStarted {
                            stream_id: format!("stream-{publisher}-{event}"),
                        },
                    );
                }
            }));
        }
        for publisher in publishers {
            publisher.join().expect("event publisher");
        }

        let drained = queue.drain(None);
        assert_eq!(drained.len(), PUBLISHERS * EVENTS_PER_PUBLISHER);
        assert!(
            drained
                .iter()
                .enumerate()
                .all(|(index, event)| event.sequence == index as u64 + 1)
        );
    }

    #[test]
    fn wakeup_callback_coalesces_until_drained_or_rearmed() {
        let queue = EventQueue::default();
        let callback = Arc::new(RwLock::new(None));
        let wakeups = AtomicUsize::new(0);

        for index in 0..3 {
            queue.publish_with_wakeup(
                &callback,
                || {
                    wakeups.fetch_add(1, Ordering::Relaxed);
                    true
                },
                StreamEvent::StreamStarted {
                    stream_id: format!("stream-{index}"),
                },
            );
        }
        assert_eq!(wakeups.load(Ordering::Relaxed), 1);

        // Re-registering while events are already queued wakes once immediately.
        queue.notify_pending_wakeup_with(|| {
            wakeups.fetch_add(1, Ordering::Relaxed);
            true
        });
        assert_eq!(wakeups.load(Ordering::Relaxed), 2);

        // Draining clears pending state so subsequent events trigger a new wakeup.
        assert_eq!(queue.drain(None).len(), 3);
        queue.notify_pending_wakeup_with(|| {
            wakeups.fetch_add(1, Ordering::Relaxed);
            true
        });
        assert_eq!(wakeups.load(Ordering::Relaxed), 2);

        // A failed wakeup attempt does not suppress the next retry.
        queue.publish_with_wakeup(
            &callback,
            || {
                wakeups.fetch_add(1, Ordering::Relaxed);
                false
            },
            StreamEvent::NextNeeded {
                stream_id: "stream-a".to_owned(),
            },
        );
        queue.publish_with_wakeup(
            &callback,
            || {
                wakeups.fetch_add(1, Ordering::Relaxed);
                true
            },
            StreamEvent::NextNeeded {
                stream_id: "stream-b".to_owned(),
            },
        );
        queue.publish_with_wakeup(
            &callback,
            || {
                wakeups.fetch_add(1, Ordering::Relaxed);
                true
            },
            StreamEvent::NextNeeded {
                stream_id: "stream-c".to_owned(),
            },
        );
        assert_eq!(wakeups.load(Ordering::Relaxed), 4);

        queue.clear();
        queue.publish_with_wakeup(
            &callback,
            || {
                wakeups.fetch_add(1, Ordering::Relaxed);
                true
            },
            StreamEvent::StreamStopped {
                stream_id: "stream-a".to_owned(),
            },
        );
        assert_eq!(wakeups.load(Ordering::Relaxed), 5);
    }
}
