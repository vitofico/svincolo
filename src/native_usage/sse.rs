use super::{
    INCOMPLETE_STREAM, INVALID_USAGE, LongStringTrimmer, MAX_BUFFER_BYTES, MessageDelta,
    NOT_REPORTED, RawValue, Surface, TOO_LARGE, TranscriptionUsage, Units, UsageEnvelope, append,
    decode, unreported, usage,
};
use serde::Deserialize;

#[derive(Default)]
pub(super) struct Events {
    // Responses end with one event that repeats the whole output next to its
    // usage. Long strings are cut before they are buffered. A JSON string
    // cannot span lines, so each line starts with a fresh trimmer.
    line: Vec<u8>,
    trimmer: LongStringTrimmer,
    data: Vec<u8>,
    kind: Option<Kind>,
    has_data: bool,
    cr: bool,
    oversized_line: bool,
    oversized_event: bool,
    done: bool,
    pub(super) failed: bool,
    result: Option<Units>,
    invalid_usage: bool,
    issue: Option<&'static str>,
    anthropic: Option<Units>,
    chat: Option<Units>,
    anthropic_delta: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    MessageStart,
    MessageDelta,
    MessageStop,
    ResponseTerminal,
    TranscriptionDone,
    Error,
    Other,
}

impl Kind {
    fn from_bytes(value: &[u8]) -> Self {
        match value {
            b"message_start" => Self::MessageStart,
            b"message_delta" => Self::MessageDelta,
            b"message_stop" => Self::MessageStop,
            b"response.completed" | b"response.incomplete" | b"response.failed" => {
                Self::ResponseTerminal
            }
            b"transcript.text.done" => Self::TranscriptionDone,
            b"error" => Self::Error,
            _ => Self::Other,
        }
    }
}

impl Events {
    pub(super) fn held(&self) -> usize {
        self.line.capacity() + self.data.capacity()
    }

    // Invalid billing data must not prevent a later provider error from being observed.
    pub(super) fn result(&self) -> Option<Units> {
        self.result.filter(|_| !self.invalid_usage)
    }

    pub(super) fn reason(&self) -> &'static str {
        self.issue.unwrap_or(if self.invalid_usage {
            INVALID_USAGE
        } else if self.done && !self.failed {
            NOT_REPORTED
        } else {
            INCOMPLETE_STREAM
        })
    }

    pub(super) fn feed(&mut self, surface: Surface, mut bytes: &[u8]) {
        while !bytes.is_empty() && !self.done {
            if std::mem::take(&mut self.cr) && bytes[0] == b'\n' {
                bytes = &bytes[1..];
                continue;
            }
            let end = memchr::memchr2(b'\r', b'\n', bytes).unwrap_or(bytes.len());
            let fragment = &bytes[..end];
            if !self.oversized_line {
                self.oversized_line = !self.trimmer.feed(&mut self.line, fragment);
            }
            if end == bytes.len() {
                break;
            }
            self.cr = bytes[end] == b'\r';
            bytes = &bytes[end + 1..];
            self.line_ended(surface);
            self.line.clear();
            self.trimmer = LongStringTrimmer::default();
            self.oversized_line = false;
        }
    }

    fn line_ended(&mut self, surface: Surface) {
        if self.oversized_line {
            self.oversized_event = true;
            return;
        }
        if self.line.is_empty() {
            self.dispatch(surface);
            self.data.clear();
            self.kind = None;
            self.has_data = false;
            self.oversized_event = false;
            return;
        }
        let mut parts = self.line.splitn(2, |&byte| byte == b':');
        let field = parts.next().unwrap_or_default();
        let value = parts.next().unwrap_or_default();
        let value = value.strip_prefix(b" ").unwrap_or(value);
        match field {
            b"event" => self.kind = Some(Kind::from_bytes(value)),
            b"data" => {
                let separator_size = usize::from(self.has_data);
                if self.data.len() + separator_size + value.len() > MAX_BUFFER_BYTES {
                    self.oversized_event = true;
                    return;
                }
                if self.has_data {
                    append(&mut self.data, b"\n", MAX_BUFFER_BYTES);
                }
                append(&mut self.data, value, MAX_BUFFER_BYTES);
                self.has_data = true;
            }
            _ => {}
        }
    }

    fn dispatch(&mut self, surface: Surface) {
        if self.kind == Some(Kind::Other) {
            // These are content deltas, pings, and other non-usage events.
            // Their size does not affect whether we can read later usage.
            return;
        }
        if self.kind == Some(Kind::Error) {
            self.failed = true;
            self.done = true;
            return;
        }
        if self.oversized_event {
            self.invalid_usage = true;
            self.issue = Some(TOO_LARGE);
            return;
        }
        if !self.has_data {
            return;
        }
        if surface == Surface::Chat {
            // A usage-bearing final chunk is optional. Require the SSE terminator
            // so a disconnected request never acquires an invented completion.
            if self.data == b"[DONE]" {
                self.result = self.chat.take();
                self.done = true;
            } else {
                #[derive(Deserialize)]
                struct Chunk<'a> {
                    usage: Option<&'a RawValue>,
                    error: Option<&'a RawValue>,
                    service_tier: Option<&'a str>,
                }
                match serde_json::from_slice::<Chunk>(&self.data) {
                    Ok(chunk) if chunk.error.is_none() => {
                        let reported = chunk.usage.is_some();
                        self.chat = chunk.usage.and_then(|raw| {
                            usage(
                                Surface::Chat,
                                UsageEnvelope {
                                    usage: raw,
                                    service_tier: chunk.service_tier,
                                },
                            )
                        });
                        if reported && self.chat.is_none() {
                            self.issue = Some(INVALID_USAGE);
                        }
                    }
                    Ok(_) => {
                        self.failed = true;
                        self.done = true
                    }
                    Err(_) => self.invalid_usage = true,
                }
            }
            return;
        }
        let Ok(event) = serde_json::from_slice::<Event>(&self.data) else {
            self.invalid_usage = true;
            return;
        };
        self.failed |= matches!(event.kind, "error" | "response.failed");
        let kind = Kind::from_bytes(event.kind.as_bytes());
        if self.kind.is_some_and(|expected| expected != kind) {
            self.invalid_usage = true;
            return;
        }
        match (surface, kind) {
            (Surface::Messages, Kind::MessageStart) => {
                if self.anthropic.is_some() {
                    self.invalid_usage = true;
                    return;
                }
                self.anthropic = event
                    .message
                    .and_then(decode)
                    .and_then(|message| usage(surface, message));
                self.invalid_usage |= self.anthropic.is_none();
            }
            (Surface::Messages, Kind::MessageDelta) => {
                self.anthropic = self
                    .anthropic
                    .zip(event.usage.and_then(decode::<MessageDelta>))
                    .and_then(|(previous, delta)| delta.apply(previous));
                self.anthropic_delta = true;
                self.invalid_usage |= self.anthropic.is_none();
            }
            (Surface::Messages, Kind::MessageStop) => {
                self.done = true;
                self.result = self.anthropic.filter(|_| self.anthropic_delta);
            }
            (Surface::Responses, Kind::ResponseTerminal) => {
                self.done = true;
                self.result = event
                    .response
                    .and_then(decode)
                    .and_then(|response| usage(surface, response));
                self.issue = event.response.map(|r| unreported(r.get().as_bytes()));
            }
            (Surface::Transcriptions, Kind::TranscriptionDone) => {
                self.done = true;
                self.result = event
                    .usage
                    .and_then(decode::<TranscriptionUsage>)
                    .and_then(TranscriptionUsage::units);
                self.issue = event.usage.map(|_| INVALID_USAGE);
            }
            (_, Kind::Error) => self.done = true,
            _ => {}
        }
    }
}

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    message: Option<&'a RawValue>,
    response: Option<&'a RawValue>,
    usage: Option<&'a RawValue>,
}
