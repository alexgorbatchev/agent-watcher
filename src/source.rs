//! Machine-independent identity of the native record behind a delivered event.
use crate::Harness;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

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

#[derive(Deserialize)]
struct NativeRecord {
    uuid: Option<Value>,
    id: Option<Value>,
    ordinal: Option<u64>,
}

/// Native record IDs survive rewrites that move a record. Other records use their end
/// position and content, so different records at one position stay distinct.
pub(crate) fn transcript_record(harness: Harness, bytes: &[u8], offset: u64) -> String {
    let text = |value: Option<Value>| match value {
        Some(Value::String(id)) if !id.is_empty() => Some(id),
        _ => None,
    };
    let native =
        serde_json::from_slice::<NativeRecord>(bytes)
            .ok()
            .and_then(|record| match harness {
                Harness::ClaudeCode => text(record.uuid).map(|id| format!("uuid:{id}")),
                Harness::Pi => text(record.id).map(|id| format!("id:{id}")),
                // Two copies that both continue reuse the same numbers for different records.
                Harness::Codex => record
                    .ordinal
                    .map(|ordinal| format!("ordinal:{ordinal}:{:x}", Sha256::digest(bytes))),
                Harness::Agy | Harness::Opencode => None,
            });
    native.unwrap_or_else(|| format!("at:{offset}:{:x}", Sha256::digest(bytes)))
}
