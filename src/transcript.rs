//! Stateful parsing with per-line backpressure and contiguous durable delivery.
use crate::{
    Acknowledgement, EventSource,
    delivery::DeliveryQueue,
    source::transcript_record,
    tailer::Line,
    watcher::{Event, Handler, Harness},
};
use agent_parser::{AgyParser, ClaudeCodeParser, CodexParser, ParsedEvent};
use std::{collections::HashMap, io, sync::Arc};
use tokio_util::sync::CancellationToken;

struct Batch {
    offset: u64,
    generation: u64,
    events: Vec<Event>,
    next: usize,
    acknowledgement: Acknowledgement,
}
pub struct TranscriptReader {
    session: Event,
    queue: Arc<DeliveryQueue>,
    batch: Option<Batch>,
    generation: Option<u64>,
    claude: ClaudeCodeParser,
    codex: CodexParser,
    agy: AgyParser,
}
impl TranscriptReader {
    pub fn new(session: Event) -> Self {
        Self {
            session,
            queue: Arc::new(DeliveryQueue::default()),
            batch: None,
            generation: None,
            claude: ClaudeCodeParser::new(),
            codex: CodexParser::new(),
            agy: AgyParser::new(),
        }
    }
    fn parse(&mut self, bytes: &[u8]) -> Result<Vec<ParsedEvent>, agent_parser::Error> {
        match self.session.harness {
            Harness::ClaudeCode => self.claude.parse_line(bytes),
            Harness::Codex => self.codex.parse_line(bytes),
            Harness::Agy => self.agy.parse_line(bytes),
            Harness::Pi => agent_parser::parse_pi_line(bytes, &self.session.parsed.cwd),
            Harness::Opencode => unreachable!("database sessions are rejected before parsing"),
        }
    }
    pub async fn process(
        &mut self,
        cancel: &CancellationToken,
        line: Line,
        handler: &Handler,
    ) -> io::Result<()> {
        if self.session.harness == Harness::Opencode {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "OpenCode events require a database snapshot",
            ));
        }
        if cancel.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "transcript delivery cancelled",
            ));
        }
        if self
            .generation
            .is_some_and(|generation| line.generation < generation)
        {
            return Ok(());
        }
        if self.generation != Some(line.generation) {
            self.claude.reset();
            self.codex.reset();
            self.agy.reset();
            self.batch = None;
            self.generation = Some(line.generation);
        }
        if line.replay {
            // Delivered before this run; only its effect on parser state matters.
            let _ = self.parse(&line.bytes);
            return Ok(());
        }
        if self
            .batch
            .as_ref()
            .is_none_or(|batch| batch.offset != line.offset || batch.generation != line.generation)
        {
            let acknowledgement = self.queue.add(line.generation, line.acknowledgement)?;
            let parsed = self.parse(&line.bytes);
            let mut events = Vec::new();
            match parsed {
                Ok(parsed) if !parsed.is_empty() => {
                    let record = transcript_record(self.session.harness, &line.bytes, line.offset);
                    let mut kinds: HashMap<String, usize> = HashMap::new();
                    for mut parsed in parsed
                        .into_iter()
                        .filter(|event| event.event_type != "run_started")
                    {
                        if parsed.cwd.is_empty() {
                            parsed.cwd.clone_from(&self.session.parsed.cwd);
                        }
                        let mut event = self.session.clone();
                        let index = kinds.entry(parsed.event_type.clone()).or_default();
                        event.source = Some(EventSource {
                            id: format!("{record}:{}:{index}", parsed.event_type),
                            revision: None,
                            updated_at: None,
                        });
                        *index += 1;
                        event.parsed = parsed;
                        events.push(event);
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(action="transcript_line_parse_failed",harness=%self.session.harness,%error)
                }
            }
            self.batch = Some(Batch {
                offset: line.offset,
                generation: line.generation,
                events,
                next: 0,
                acknowledgement,
            });
        }
        let batch = self.batch.as_mut().expect("batch initialized above");
        if batch.events.is_empty() {
            batch.acknowledgement.acknowledge()?;
        }
        while batch.next < batch.events.len() {
            let acknowledgement =
                (batch.next + 1 == batch.events.len()).then(|| batch.acknowledgement.clone());
            handler(cancel, batch.events[batch.next].clone(), acknowledgement).await?;
            batch.next += 1;
        }
        self.batch = None;
        Ok(())
    }
}
