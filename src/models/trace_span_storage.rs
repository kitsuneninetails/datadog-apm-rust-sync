use crate::{models::span::Span, TraceId};
use std::collections::HashMap;

#[derive(Default)]
struct TraceEntry {
    /// Number of spans in this trace which have been opened but not yet closed.
    open_counter: usize,
    /// Spans in this trace which have been closed.
    spans: Vec<Span>,
}

pub(crate) struct TraceSpanStorage {
    traces: HashMap<TraceId, TraceEntry>,
}

impl TraceSpanStorage {
    pub fn new() -> Self {
        TraceSpanStorage {
            traces: HashMap::new(),
        }
    }

    /// Record that a span has been opened for the given trace.
    pub fn open_span(&mut self, trace_id: TraceId) {
        self.traces.entry(trace_id).or_default().open_counter += 1;
    }

    /// Record a closed span for the given trace.  If this was the last open span in
    /// the trace and `flush_when_done` is set, the trace is removed and its spans are
    /// returned so they can be sent.
    pub fn close_span(
        &mut self,
        trace_id: TraceId,
        span: Span,
        flush_when_done: bool,
    ) -> Option<Vec<Span>> {
        let entry = self.traces.entry(trace_id).or_default();
        entry.open_counter = entry.open_counter.saturating_sub(1);
        entry.spans.push(span);

        if flush_when_done && entry.open_counter == 0 {
            Some(self.drain_spans_for_trace(trace_id))
        } else {
            None
        }
    }

    /// Drain the spans and return the vector for the given trace.  If the trace
    /// doesn't exist, return an empty vector.
    pub fn drain_spans_for_trace(&mut self, trace_id: TraceId) -> Vec<Span> {
        self.traces
            .remove(&trace_id)
            .map(|entry| entry.spans)
            .unwrap_or_default()
    }

    /// Return the spans for the trace for debugging purposes.
    pub(crate) fn get_spans_for_trace(&self, trace_id: TraceId) -> Option<Vec<Span>> {
        self.traces.get(&trace_id).map(|entry| entry.spans.clone())
    }
}
