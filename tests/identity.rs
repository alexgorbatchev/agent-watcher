use agent_parser::{ParsedEvent, parse_opencode_message_data, parse_opencode_part_data};
use agent_watcher::{
    Event, EventSource, Handler, Harness,
    checkpoint::CheckpointStore,
    opencode::OpencodeReader,
    tailer::{CursorStore, DeliveryMode, Tailer, WatcherRegistry},
    transcript::TranscriptReader,
};
use std::{
    collections::HashSet,
    fs, io,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

const TRANSCRIPTS: [Harness; 4] = [
    Harness::ClaudeCode,
    Harness::Pi,
    Harness::Codex,
    Harness::Agy,
];

/// Each fixture repeats a user message and needs earlier lines to interpret later ones
/// where the harness has a stateful parser.
fn fixture(harness: Harness) -> &'static [&'static str] {
    match harness {
        Harness::ClaudeCode => &[
            r#"{"type":"user","uuid":"u1","sessionId":"s","timestamp":"2026-01-01T00:00:00Z","message":{"role":"user","content":"yes"}}"#,
            r#"{"type":"assistant","uuid":"a1","sessionId":"s","timestamp":"2026-01-01T00:00:01Z","message":{"id":"m","role":"assistant","content":[{"type":"thinking","thinking":"plan"},{"type":"text","text":"one"},{"type":"text","text":"two"}],"usage":{"input_tokens":5,"output_tokens":2}}}"#,
            r#"{"type":"assistant","uuid":"a2","sessionId":"s","timestamp":"2026-01-01T00:00:02Z","message":{"id":"m","role":"assistant","content":[{"type":"text","text":"three"}],"usage":{"input_tokens":5,"output_tokens":2}}}"#,
            r#"{"type":"user","uuid":"u2","sessionId":"s","timestamp":"2026-01-01T00:00:00Z","message":{"role":"user","content":"yes"}}"#,
        ],
        Harness::Pi => &[
            r#"{"type":"session","id":"s","timestamp":"2026-01-01T00:00:00Z","cwd":"/work"}"#,
            r#"{"type":"message","id":"e1","timestamp":"2026-01-01T00:00:00Z","message":{"role":"user","content":[{"type":"text","text":"yes"}]}}"#,
            r#"{"type":"message","id":"e2","timestamp":"2026-01-01T00:00:00Z","message":{"role":"user","content":[{"type":"text","text":"yes"}]}}"#,
        ],
        Harness::Codex => &[
            r#"{"type":"session_meta","ordinal":0,"timestamp":"2026-01-01T00:00:00Z","payload":{"id":"s","cwd":"/work","timestamp":"2026-01-01T00:00:00Z","history_mode":"paginated"}}"#,
            r#"{"type":"event_msg","ordinal":1,"timestamp":"2026-01-01T00:00:01Z","payload":{"type":"task_started"}}"#,
            r#"{"type":"turn_context","ordinal":2,"timestamp":"2026-01-01T00:00:01Z","payload":{"cwd":"/work","model":"model","approval_policy":"never"}}"#,
            r#"{"type":"event_msg","ordinal":3,"timestamp":"2026-01-01T00:00:01Z","payload":{"type":"item_completed","item":{"type":"UserMessage","id":"i1","content":[{"type":"text","text":"yes"}]}}}"#,
            r#"{"type":"response_item","ordinal":4,"timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}"#,
            r#"{"type":"event_msg","ordinal":5,"timestamp":"2026-01-01T00:00:02Z","payload":{"type":"item_completed","item":{"type":"AgentMessage","id":"i2","content":[{"type":"Text","text":"done"}]}}}"#,
            r#"{"type":"event_msg","ordinal":6,"timestamp":"2026-01-01T00:00:01Z","payload":{"type":"item_completed","item":{"type":"UserMessage","id":"i3","content":[{"type":"text","text":"yes"}]}}}"#,
            r#"{"type":"event_msg","ordinal":7,"timestamp":"2026-01-01T00:00:03Z","payload":{"type":"task_complete","last_agent_message":"done"}}"#,
        ],
        Harness::Agy => &[
            r#"{"step_index":0,"type":"USER_INPUT","created_at":"2026-01-01T00:00:00Z","content":"yes"}"#,
            r#"{"step_index":1,"type":"PLANNER_RESPONSE","created_at":"2026-01-01T00:00:01Z","content":"run","model":"model","tool_calls":[{"id":"c1","name":"read","args":{}},{"id":"c2","name":"read","args":{}}]}"#,
            r#"{"step_index":2,"type":"GENERIC","created_at":"2026-01-01T00:00:02Z","content":"same"}"#,
            r#"{"step_index":2,"type":"GENERIC","created_at":"2026-01-01T00:00:02Z","content":"same"}"#,
            r#"{"step_index":0,"type":"USER_INPUT","created_at":"2026-01-01T00:00:00Z","content":"yes"}"#,
        ],
        Harness::Opencode => unreachable!("OpenCode sessions live in a database"),
    }
}
fn session(harness: Harness) -> Event {
    Event {
        parsed: ParsedEvent::default(),
        harness,
        harness_version: "1".into(),
        session_id: "s".into(),
        subagent_id: None,
        pid: 1,
        source: None,
    }
}
fn collector() -> (Handler, Arc<Mutex<Vec<Event>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let output = events.clone();
    let handler: Handler = Arc::new(move |_, event, acknowledge| {
        output.lock().unwrap().push(event);
        Box::pin(async move { acknowledge.map_or(Ok(()), |ack| ack.acknowledge()) })
    });
    (handler, events)
}
/// Runs one observer over the file until `limit` new lines are committed, then persists.
async fn observe(harness: Harness, path: &Path, cursors: &Path, limit: usize) -> Vec<Event> {
    let store = Arc::new(CursorStore::open(cursors).unwrap());
    let registry = WatcherRegistry::new().unwrap();
    let tailer = Tailer::new(path, store.clone(), registry, DeliveryMode::Explicit)
        .unwrap()
        .with_context_replay(true);
    let reader = Arc::new(tokio::sync::Mutex::new(TranscriptReader::new(session(
        harness,
    ))));
    let (handler, events) = collector();
    let cancel = CancellationToken::new();
    let mut committed = 0;
    let result = tailer
        .read_available(&cancel, |line| {
            let stop = !line.replay && committed == limit;
            committed += usize::from(!line.replay);
            let (reader, handler, cancel) = (reader.clone(), handler.clone(), cancel.clone());
            async move {
                if stop {
                    return Err(io::Error::other("observer stopped"));
                }
                reader.lock().await.process(&cancel, line, &handler).await
            }
        })
        .await;
    assert_eq!(result.is_err(), committed > limit);
    store.flush().unwrap();
    std::mem::take(&mut *events.lock().unwrap())
}
fn ids(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .map(|event| event.source.as_ref().unwrap().id.clone())
        .collect()
}

#[tokio::test]
async fn copies_and_replays_share_identities_while_repeated_messages_stay_distinct() {
    for harness in TRANSCRIPTS {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("original");
        let copy = dir.path().join("copied/elsewhere");
        fs::create_dir(copy.parent().unwrap()).unwrap();
        let content = fixture(harness).join("\n") + "\n";
        fs::write(&original, &content).unwrap();
        fs::write(&copy, &content).unwrap();
        let first = observe(harness, &original, &dir.path().join("1"), usize::MAX).await;
        let again = observe(harness, &original, &dir.path().join("2"), usize::MAX).await;
        let copied = observe(harness, &copy, &dir.path().join("3"), usize::MAX).await;
        assert_eq!(first, again, "{harness}");
        assert_eq!(first, copied, "{harness}");
        let unique: HashSet<_> = ids(&first).into_iter().collect();
        assert_eq!(unique.len(), first.len(), "{harness}: {:?}", ids(&first));
        let repeated = first
            .iter()
            .filter(|event| event.parsed.data.content.as_deref() == Some("yes"))
            .count();
        assert_eq!(repeated, 2, "{harness}");
        assert!(first.iter().all(|event| {
            event
                .source
                .as_ref()
                .is_some_and(|source| source.revision.is_none())
        }));
    }
}

#[tokio::test]
async fn restarting_after_any_line_delivers_the_same_events_once() {
    for harness in TRANSCRIPTS {
        let lines = fixture(harness);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transcript");
        fs::write(&path, lines.join("\n") + "\n").unwrap();
        let expected = observe(harness, &path, &dir.path().join("whole"), usize::MAX).await;
        for stop in 1..lines.len() {
            let cursors = dir.path().join(format!("stop-{stop}"));
            let mut events = observe(harness, &path, &cursors, stop).await;
            events.extend(observe(harness, &path, &cursors, usize::MAX).await);
            assert_eq!(events, expected, "{harness} restarted after line {stop}");
            assert!(
                observe(harness, &path, &cursors, usize::MAX)
                    .await
                    .is_empty()
            );
        }
    }
}

#[tokio::test]
async fn native_ids_survive_moved_records_and_records_without_ids_use_position_and_content() {
    let dir = tempfile::tempdir().unwrap();
    let read = async |harness, name: &str, content: String| {
        let path = dir.path().join(name);
        fs::write(&path, content).unwrap();
        ids(&observe(
            harness,
            &path,
            &dir.path().join(format!("{name}.cursor")),
            usize::MAX,
        )
        .await)
    };
    let claude = fixture(Harness::ClaudeCode)[0];
    let first = read(Harness::ClaudeCode, "a", format!("{claude}\n")).await;
    let moved = read(Harness::ClaudeCode, "b", format!("{{}}\n{claude}\n")).await;
    assert_eq!(first, moved);
    assert_eq!(first, ["uuid:u1:turn_start:0"]);

    let legacy = |text: &str| {
        format!(
            r#"{{"type":"response_item","timestamp":"2026-01-01T00:00:00Z","payload":{{"type":"message","role":"user","content":[{{"type":"input_text","text":"{text}"}}]}}}}"#
        ) + "\n"
    };
    let twice = read(Harness::Codex, "c", legacy("yes") + &legacy("yes")).await;
    assert_eq!(twice.len(), 2);
    assert_ne!(twice[0], twice[1]);
    let other = read(Harness::Codex, "d", legacy("no!")).await;
    assert_ne!(twice[0], other[0]);
    assert!(other[0].starts_with(&format!("at:{}:", legacy("no!").len())));
}

#[tokio::test]
async fn an_unfinished_line_at_a_start_at_end_offset_is_read_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("transcript");
    fs::write(&path, "history\nunfin").unwrap();
    let tailer = Tailer::new(
        &path,
        Arc::new(CursorStore::open(dir.path().join("cursors")).unwrap()),
        WatcherRegistry::new().unwrap(),
        DeliveryMode::Automatic,
    )
    .unwrap()
    .with_start_at_end(true)
    .with_context_replay(true);
    let cancel = CancellationToken::new();
    let mut lines = Vec::new();
    for content in ["history\nunfin", "history\nunfinished\n"] {
        fs::write(&path, content).unwrap();
        tailer
            .read_available(&cancel, |line| {
                lines.push((String::from_utf8(line.bytes).unwrap(), line.replay));
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();
    }
    assert_eq!(
        lines,
        [("history".into(), true), ("unfinished".into(), false)]
    );
    assert_eq!(tailer.committed_offset(), 19);
}

#[tokio::test]
async fn a_rejected_line_spanning_a_start_at_end_offset_is_retried_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("transcript");
    fs::write(&path, "history\nunfin").unwrap();
    let tailer = Tailer::new(
        &path,
        Arc::new(CursorStore::open(dir.path().join("cursors")).unwrap()),
        WatcherRegistry::new().unwrap(),
        DeliveryMode::Automatic,
    )
    .unwrap()
    .with_start_at_end(true)
    .with_context_replay(true);
    let cancel = CancellationToken::new();
    // Establishes the end offset, then stops before the replay finishes.
    let _ = tailer
        .read_available(&cancel, |_| {
            std::future::ready(Err(io::Error::other("interrupted")))
        })
        .await;
    fs::write(&path, "history\nunfinished\n").unwrap();
    let mut lines = Vec::new();
    for reject in [true, false] {
        let _ = tailer
            .read_available(&cancel, |line| {
                let fail = reject && !line.replay;
                lines.push(String::from_utf8(line.bytes).unwrap());
                std::future::ready(if fail {
                    Err(io::Error::other("backpressure"))
                } else {
                    Ok(())
                })
            })
            .await;
    }
    assert_eq!(lines, ["history", "unfinished", "unfinished"]);
}

#[tokio::test]
async fn an_interrupted_context_replay_restarts_without_corrupting_parser_state() {
    let harness = Harness::ClaudeCode;
    let lines = fixture(harness);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("transcript");
    let cursors = dir.path().join("cursors");
    fs::write(&path, lines.join("\n") + "\n").unwrap();
    let expected = observe(harness, &path, &dir.path().join("whole"), usize::MAX).await;
    let before = observe(harness, &path, &cursors, 2).await;
    let tailer = Tailer::new(
        &path,
        Arc::new(CursorStore::open(&cursors).unwrap()),
        WatcherRegistry::new().unwrap(),
        DeliveryMode::Explicit,
    )
    .unwrap()
    .with_context_replay(true);
    let mut generations = Vec::new();
    for fail in [true, false] {
        let _ = tailer
            .read_available(&CancellationToken::new(), |line| {
                generations.push((line.generation, line.replay));
                std::future::ready(if fail {
                    Err(io::Error::other("interrupted"))
                } else {
                    Ok(())
                })
            })
            .await;
    }
    assert!(generations[1].0 > generations[0].0);
    assert_eq!(
        generations.iter().map(|line| line.1).collect::<Vec<_>>(),
        [true, true, true, false, false]
    );
    let mut resumed = before;
    resumed.extend(observe(harness, &path, &cursors, usize::MAX).await);
    assert_eq!(resumed, expected);
}

#[tokio::test]
async fn an_edited_opencode_part_keeps_its_identity_and_changes_revision() {
    use agent_parser::{OpencodeMessage, OpencodePart, OpencodeSession, OpencodeSessionSnapshot};
    let snapshot = |text: &str, updated: i64| OpencodeSessionSnapshot {
        session: OpencodeSession {
            id: "s".into(),
            ..Default::default()
        },
        messages: vec![OpencodeMessage {
            id: "m".into(),
            session_id: "s".into(),
            time_created: 1,
            time_updated: None,
            data: parse_opencode_message_data(r#"{"role":"assistant"}"#).unwrap(),
        }],
        parts: ["p1", "p2"]
            .map(|id| OpencodePart {
                id: id.into(),
                message_id: "m".into(),
                session_id: "s".into(),
                time_created: 2,
                time_updated: Some(updated),
                data: parse_opencode_part_data(&format!(r#"{{"type":"text","text":"{text}"}}"#))
                    .unwrap(),
            })
            .into(),
    };
    let mut observers = Vec::new();
    for _ in 0..2 {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(CheckpointStore::open(dir.path().join("revisions")).unwrap());
        let reader = OpencodeReader::new(dir.path().join("unused"), store);
        let (handler, events) = collector();
        for (text, updated) in [("draft", 5), ("final", 9)] {
            reader
                .deliver_snapshot(
                    &CancellationToken::new(),
                    &session(Harness::Opencode),
                    snapshot(text, updated),
                    &handler,
                )
                .await
                .unwrap();
        }
        let events = events.lock().unwrap().clone();
        observers.push(events);
    }
    assert_eq!(observers[0], observers[1]);
    let sources: Vec<EventSource> = observers[0]
        .iter()
        .map(|event| event.source.clone().unwrap())
        .collect();
    assert_eq!(sources.len(), 4);
    assert_ne!(sources[0].id, sources[1].id);
    assert_eq!(sources[0].id, sources[2].id);
    assert_ne!(sources[0].revision, sources[2].revision);
    assert_eq!(
        (sources[0].updated_at, sources[2].updated_at),
        (Some(5), Some(9))
    );
    let wire = serde_json::to_value(&observers[0][0]).unwrap();
    assert_eq!(wire["source"]["id"], sources[0].id);
    assert_eq!(
        serde_json::from_value::<Event>(wire).unwrap(),
        observers[0][0]
    );
}

#[tokio::test]
async fn codex_copies_that_both_continue_keep_their_own_records() {
    let dir = tempfile::tempdir().unwrap();
    let shared = fixture(Harness::Codex)[..4].join("\n") + "\n";
    let mut copies = Vec::new();
    for text in ["left", "right"] {
        let path = dir.path().join(text);
        let own = format!(
            r#"{{"type":"event_msg","ordinal":4,"timestamp":"2026-01-01T00:00:05Z","payload":{{"type":"item_completed","item":{{"type":"AgentMessage","id":"i9","content":[{{"type":"Text","text":"{text}"}}]}}}}}}"#
        );
        fs::write(&path, format!("{shared}{own}\n")).unwrap();
        let cursor = dir.path().join(format!("{text}.cursor"));
        copies.push(ids(
            &observe(Harness::Codex, &path, &cursor, usize::MAX).await
        ));
    }
    let last = copies[0].len() - 1;
    assert_eq!(copies[0][..last], copies[1][..last]);
    assert_ne!(copies[0][last], copies[1][last]);
}
