use super::{
    MAX_BUFFER_BYTES, MessageDelta, RawValue, Surface, TranscriptionUsage, Units, UsageEnvelope,
    append, decode, fits, usage,
};
use serde::Deserialize;

#[derive(Default)]
pub(super) struct Events {
    line: Vec<u8>,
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
    // Invalid billing data must not prevent a later provider error from being observed.
    pub(super) fn result(&self) -> Option<Units> {
        self.result.filter(|_| !self.invalid_usage)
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
                if fits(&self.line, fragment) {
                    append(&mut self.line, fragment, MAX_BUFFER_BYTES);
                } else {
                    self.oversized_line = true;
                }
            }
            if end == bytes.len() {
                break;
            }
            self.cr = bytes[end] == b'\r';
            bytes = &bytes[end + 1..];
            self.line_ended(surface);
            self.line.clear();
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
                        self.chat = chunk.usage.and_then(|raw| {
                            usage(
                                Surface::Chat,
                                UsageEnvelope {
                                    usage: raw,
                                    service_tier: chunk.service_tier,
                                },
                            )
                        });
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
            }
            (Surface::Transcriptions, Kind::TranscriptionDone) => {
                self.done = true;
                self.result = event
                    .usage
                    .and_then(decode::<TranscriptionUsage>)
                    .and_then(TranscriptionUsage::units);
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
