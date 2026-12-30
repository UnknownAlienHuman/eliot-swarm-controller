use std::collections::VecDeque;

use serde::Serialize;

const MAX_EVENTS: usize = 128;
const MAX_BYTES: usize = 256 * 1024;
const OVERFLOW_GAP: &str = "Native early-event buffer exceeded its bound";

/// Holds early native events in arrival order until the adapter can associate
/// them. An overflow discards the queue and schedules a source gap.
pub struct EarlyEventBuffer<T> {
    events: VecDeque<(T, usize)>,
    bytes: usize,
}

impl<T> Default for EarlyEventBuffer<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> EarlyEventBuffer<T> {
    pub fn new() -> Self {
        Self {
            events: VecDeque::new(),
            bytes: 0,
        }
    }

    /// Discard the buffered prefix and incoming event when the bound would be
    /// exceeded. Keep the earliest gap already pending for this source.
    pub fn push(&mut self, event: T, deferred_gap: &mut Option<impl From<&'static str>>)
    where
        T: Serialize,
    {
        if self.events.len() < MAX_EVENTS
            && let Ok(encoded) = serde_json::to_vec(&event)
            && encoded.len() <= MAX_BYTES - self.bytes
        {
            let size = encoded.len();
            self.events.push_back((event, size));
            self.bytes += size;
        } else {
            self.clear();
            deferred_gap.get_or_insert_with(|| OVERFLOW_GAP.into());
        }
    }

    pub fn front(&self) -> Option<&T> {
        self.events.front().map(|(event, _)| event)
    }

    pub fn pop_front(&mut self) -> Option<T> {
        let (event, size) = self.events.pop_front()?;
        self.bytes -= size;
        Some(event)
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.events.iter().map(|(event, _)| event)
    }

    /// Take an event that can be associated independently of the head.
    pub fn take_first(&mut self, matches: impl FnMut(&T) -> bool) -> Option<T> {
        let index = self.iter().position(matches)?;
        let (event, size) = self.events.remove(index)?;
        self.bytes -= size;
        Some(event)
    }

    pub fn clear(&mut self) {
        self.events.clear();
        self.bytes = 0;
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}
