//! Machine-independent identity of the native record behind a delivered event.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Identifies an event within its harness, session, and subagent. Copies and replays
/// of a record keep its identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSource {
    pub id: String,
    /// Content fingerprint of a record its harness can edit in place. A delivery with the
    /// same `id` and a different revision replaces the earlier one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// When the harness last changed the record, in Unix milliseconds. Orders revisions
    /// from different copies of a session. Absent where the harness does not record it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
}

/// Names the events of one transcript. Several can come from one record, so each is numbered among
/// those of its type.
#[derive(Default)]
pub(crate) struct SourceCounter {
    record: String,
    kinds: HashMap<String, usize>,
}
impl SourceCounter {
    pub fn next(&mut self, record: &str, event_type: &str) -> String {
        if self.record != record {
            self.record = record.into();
            self.kinds.clear();
        }
        let index = self.kinds.entry(event_type.into()).or_default();
        let id = format!("{record}:{event_type}:{index}");
        *index += 1;
        id
    }
}
