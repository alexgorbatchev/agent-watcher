//! Stored sessions, read once from start to end. Records get the identities that live observation
//! gives them, so a session seen both ways is recognized as one.
use crate::{EventSource, opencode::opencode_events, source::SourceCounter};
use agent_parser::{
    DiscoverOptions, Discovery, Error, Harness, OpencodeDb, ParsedEvent, SessionSource,
    discover_sessions_until, visit_stored_session,
};

/// Every session the parser can find for the current user, newest first. Discovery reads harness
/// storage without modifying it.
pub fn discover(options: &DiscoverOptions, is_cancelled: impl Fn() -> bool) -> Discovery {
    let mut found = discover_sessions_until(options, is_cancelled);
    found.sources.sort_by(|a, b| {
        (b.modified_at, &a.session_id, &a.path).cmp(&(a.modified_at, &b.session_id, &b.path))
    });
    found
}

/// The session and subagent that live observation reports for the same transcript.
pub fn identity(source: &SessionSource) -> (String, Option<String>) {
    let own = source.session_id.clone();
    if !source.subagent {
        return (own, None);
    }
    // Claude Code subagents run inside their parent's session. Others have a session of their own.
    if source.harness == Harness::ClaudeCode && !source.parent_session_id.is_empty() {
        (source.parent_session_id.clone(), Some(own))
    } else {
        (own.clone(), Some(own))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredEvent {
    pub parsed: ParsedEvent,
    /// Absent for `run_started`, which describes the session rather than a record.
    pub source: Option<EventSource>,
}

/// Read a session in recorded order. Return false from `visit` to stop. Lines that cannot be read
/// go to `report`, and reading continues.
///
/// `read_at` is the current time in Unix milliseconds. Records without a time of their own get the
/// time of the record before them, or of the session's last change.
pub fn read(
    source: &SessionSource,
    read_at: i64,
    mut visit: impl FnMut(StoredEvent) -> bool,
    report: impl FnMut(Error),
) -> Result<(), Error> {
    let mut last = source.modified_at;
    let mut date = |mut event: StoredEvent| {
        // Parsers use zero or the current time when a record has none.
        if event.parsed.timestamp <= 0 || event.parsed.timestamp >= read_at {
            event.parsed.timestamp = last;
        }
        last = event.parsed.timestamp;
        event
    };
    if source.harness == Harness::Opencode {
        let snapshot = OpencodeDb::open(&source.path)?.session_snapshot(&source.session_id)?;
        let header = agent_parser::reconstruct_session_events(&snapshot.session, &[], &[])
            .into_iter()
            .map(|parsed| StoredEvent {
                parsed,
                source: None,
            });
        for event in header.chain(opencode_events(snapshot)?) {
            if !visit(date(event)) {
                break;
            }
        }
        return Ok(());
    }
    let mut counter = SourceCounter::default();
    visit_stored_session(
        source,
        |mut parsed| {
            let record = parsed.record.take();
            if parsed.event_type == "run_started" {
                return visit(date(StoredEvent {
                    parsed,
                    source: None,
                }));
            }
            // Codex can hold the start of a turn that never got any activity. Live observation
            // does not deliver it either, and it would be named differently once the turn goes on.
            let Some(record) = record else { return true };
            let source = Some(EventSource {
                id: counter.next(&record.id, &parsed.event_type),
                revision: record.revision,
                updated_at: record.updated_at,
            });
            visit(date(StoredEvent { parsed, source }))
        },
        report,
    )
}
