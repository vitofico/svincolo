mod sse;
mod trim;
use serde::Deserialize;
use serde_json::value::RawValue;
use sse::Events;
use trim::{LongStringTrimmer, VECTOR_LIMIT, VectorTrimmer};

use crate::config::Surface;

// JSON uses one buffer. SSE uses separate buffers for the current line and
// its event's data, each capped independently.
pub const MAX_BUFFER_BYTES: usize = 512 * 1024;
// Most answers never hold more than this. The observer grows its share later.
const FIRST_RESERVATION: usize = 16 * 1024;

/// Billing uses mutually exclusive categories, unlike provider wire totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Tokens {
    #[serde(deserialize_with = "or_default")]
    pub input_tokens: u64,
    #[serde(deserialize_with = "or_default")]
    pub cache_read_input_tokens: u64,
    #[serde(deserialize_with = "or_default")]
    pub cache_creation_input_tokens: u64,
    #[serde(deserialize_with = "or_default")]
    pub output_tokens: u64,
}

/// Some providers send null for a counter that does not apply.
pub(crate) fn or_default<'de, D, T>(de: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Option::deserialize(de).map(Option::unwrap_or_default)
}

impl Tokens {
    fn text(input_tokens: u64, output_tokens: u64) -> Self {
        Self {
            input_tokens,
            output_tokens,
            ..Self::default()
        }
    }

    pub fn add(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.cache_read_input_tokens = self
            .cache_read_input_tokens
            .saturating_add(other.cache_read_input_tokens);
        self.cache_creation_input_tokens = self
            .cache_creation_input_tokens
            .saturating_add(other.cache_creation_input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Units {
    pub tokens: Tokens,
    pub audio_input_tokens: Option<u64>,
    pub audio_duration_ms: Option<u64>,
    pub image_input_tokens: Option<u64>,
    pub image_output_tokens: Option<u64>,
    pub cache_creation: Option<CacheCreation>,
    pub service_tier: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub struct CacheCreation {
    pub ephemeral_5m_input_tokens: u64,
    pub ephemeral_1h_input_tokens: u64,
}

impl CacheCreation {
    fn matches(self, total: u64) -> bool {
        self.ephemeral_5m_input_tokens
            .checked_add(self.ephemeral_1h_input_tokens)
            == Some(total)
    }
}

impl From<Tokens> for Units {
    fn from(tokens: Tokens) -> Self {
        Self {
            tokens,
            ..Self::default()
        }
    }
}

#[cfg(test)]
impl From<[u64; 4]> for Units {
    fn from(
        [
            input_tokens,
            cache_read_input_tokens,
            cache_creation_input_tokens,
            output_tokens,
        ]: [u64; 4],
    ) -> Self {
        Tokens {
            input_tokens,
            cache_read_input_tokens,
            cache_creation_input_tokens,
            output_tokens,
        }
        .into()
    }
}

pub struct NativeUsage {
    surface: Surface,
    body: Body,
    stopped: Option<&'static str>,
}

// Why an inspected answer has no usage. Logged as observation_skipped.
const TOO_LARGE: &str = "too_large";
const INVALID_USAGE: &str = "invalid_usage";
const NOT_REPORTED: &str = "not_reported";
const INCOMPLETE_STREAM: &str = "incomplete_stream";

enum Body {
    Ignore,
    Json(Vec<u8>, usize),
    Embeddings(Vec<u8>, VectorTrimmer),
    // Long answers and images carry megabytes of text, so strings are cut.
    Trimmed(Vec<u8>, LongStringTrimmer),
    Events(Box<Events>),
    // A transcript in plain text or as subtitles, and whether it has any bytes.
    Transcript(bool),
}

impl NativeUsage {
    pub fn new(surface: Surface, content_type: &str) -> Self {
        let media_type = content_type.split(';').next().unwrap_or_default().trim();
        let json = media_type.eq_ignore_ascii_case("application/json");
        let body = if surface == Surface::Embeddings && json {
            Body::Embeddings(Vec::new(), VectorTrimmer::default())
        } else if json {
            Body::Trimmed(Vec::new(), LongStringTrimmer::default())
        } else if !matches!(surface, Surface::Embeddings | Surface::Images)
            && media_type.eq_ignore_ascii_case("text/event-stream")
        {
            Body::Events(Box::default())
        } else if surface == Surface::Transcriptions
            && ["text/plain", "text/vtt", "application/x-subrip"]
                .iter()
                .any(|kind| media_type.eq_ignore_ascii_case(kind))
        {
            Body::Transcript(false)
        } else {
            Body::Ignore
        };
        Self {
            surface,
            body,
            stopped: None,
        }
    }

    /// The memory to reserve before the first byte. See `held` for the rest.
    pub fn reservation(&mut self, length: Option<u64>) -> Option<usize> {
        // Small fixed-length JSON bodies can take the ordinary path even for
        // images and embeddings. Cap vector capacity at the reserved size.
        match self.body {
            Body::Ignore => None,
            Body::Transcript(_) => Some(0),
            Body::Events(_) => Some(FIRST_RESERVATION),
            _ if length.is_some_and(|n| n <= MAX_BUFFER_BYTES as u64) => {
                let size = length?.max(1) as usize;
                self.body = Body::Json(Vec::new(), size);
                Some(size)
            }
            _ => Some(FIRST_RESERVATION),
        }
    }

    /// The memory that the buffers take now.
    pub fn held(&self) -> usize {
        match &self.body {
            Body::Json(buffer, _) | Body::Trimmed(buffer, _) | Body::Embeddings(buffer, _) => {
                buffer.capacity()
            }
            Body::Events(events) => events.held(),
            Body::Transcript(_) | Body::Ignore => 0,
        }
    }

    pub fn feed(&mut self, bytes: &[u8]) {
        let stopped = match &mut self.body {
            Body::Json(buffer, limit) => {
                let fits = bytes.len() <= *limit - buffer.len();
                if fits {
                    append(buffer, bytes, *limit);
                }
                (!fits).then_some(TOO_LARGE)
            }
            Body::Embeddings(buffer, trimmer) => {
                (!trimmer.feed(buffer, bytes)).then_some(if buffer.len() >= VECTOR_LIMIT {
                    TOO_LARGE
                } else {
                    INVALID_USAGE
                })
            }
            Body::Trimmed(buffer, trimmer) => (!trimmer.feed(buffer, bytes)).then_some(TOO_LARGE),
            Body::Events(events) => {
                events.feed(self.surface, bytes);
                None
            }
            Body::Transcript(filled) => {
                *filled |= !bytes.is_empty();
                None
            }
            Body::Ignore => None,
        };
        if stopped.is_some() {
            self.stopped = stopped;
            self.body = Body::Ignore;
        }
    }

    /// Explains a missing result. A body can end before all of it was seen.
    pub fn reason(&self, ended: bool) -> &'static str {
        match &self.body {
            Body::Ignore => self.stopped.unwrap_or(NOT_REPORTED),
            Body::Events(events) => events.reason(),
            _ if !ended => INCOMPLETE_STREAM,
            Body::Transcript(_) => NOT_REPORTED,
            Body::Json(buffer, _) | Body::Trimmed(buffer, _) | Body::Embeddings(buffer, _) => {
                unreported(buffer)
            }
        }
    }

    pub fn finish(&mut self) -> Option<Units> {
        match &mut self.body {
            Body::Embeddings(_, state) if !state.complete() => None,
            Body::Json(buffer, _) | Body::Trimmed(buffer, _) | Body::Embeddings(buffer, _) => {
                let envelope: UsageEnvelope<'_> = serde_json::from_slice(buffer).ok()?;
                match self.surface {
                    Surface::Embeddings => decode::<EmbeddingUsage>(envelope.usage)?.units(),
                    Surface::Transcriptions => {
                        decode::<TranscriptionUsage>(envelope.usage)?.units()
                    }
                    Surface::Images => decode::<ImageUsage>(envelope.usage)?.units(),
                    _ => usage(self.surface, envelope),
                }
            }
            _ => self.terminal(),
        }
    }

    pub fn stream_failed(&self) -> bool {
        matches!(&self.body,Body::Events(events) if events.failed)
    }

    pub fn terminal(&self) -> Option<Units> {
        match &self.body {
            Body::Events(events) => events.result(),
            _ => None,
        }
    }

    /// Flat-rate images are charged from completed outputs, never requested n.
    /// Ignore malformed or token-bearing responses to prevent double charging.
    pub fn image_count(&self) -> Option<u64> {
        #[derive(Deserialize)]
        struct Answer<'a> {
            #[serde(borrow)]
            usage: Option<&'a RawValue>,
            #[serde(deserialize_with = "count_images")]
            data: u64,
        }
        let (Body::Trimmed(buffer, _) | Body::Json(buffer, _)) = &self.body else {
            return None;
        };
        let answer: Answer<'_> = serde_json::from_slice(buffer).ok()?;
        (answer.usage.is_none() && answer.data > 0).then_some(answer.data)
    }

    pub fn has_transcript(&self) -> bool {
        #[derive(Deserialize)]
        struct Transcript<'a> {
            #[serde(borrow)]
            text: &'a RawValue,
        }

        match (&self.body, self.surface) {
            (Body::Transcript(filled), _) => *filled,
            (Body::Json(buffer, _) | Body::Trimmed(buffer, _), Surface::Transcriptions) => {
                serde_json::from_slice::<Transcript>(buffer)
                    .is_ok_and(|transcript| transcript.text.get().starts_with('"'))
            }
            _ => false,
        }
    }
}

// Count in place. A single observed answer must not allocate a Vec of
// output metadata in addition to the reserved inspection buffer.
fn count_images<'de, D: serde::Deserializer<'de>>(de: D) -> Result<u64, D::Error> {
    struct Counter;
    impl<'de> serde::de::Visitor<'de> for Counter {
        type Value = u64;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a list of image results")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<u64, A::Error> {
            #[derive(Deserialize)]
            struct Image<'a> {
                // Raw text, because a string with escapes cannot be borrowed.
                #[serde(borrow)]
                b64_json: Option<&'a RawValue>,
                #[serde(borrow)]
                url: Option<&'a RawValue>,
            }
            let filled = |field: Option<&RawValue>| {
                field.is_some_and(|raw| raw.get().starts_with('"') && raw.get().len() > 2)
            };
            let mut count = 0;
            while let Some(image) = seq.next_element::<Image<'de>>()? {
                if !filled(image.b64_json) && !filled(image.url) {
                    return Err(serde::de::Error::custom("incomplete image result"));
                }
                count += 1;
            }
            Ok(count)
        }
    }
    de.deserialize_seq(Counter)
}

fn unreported(body: &[u8]) -> &'static str {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        usage: Option<&'a RawValue>,
    }
    match serde_json::from_slice::<Envelope<'_>>(body) {
        Ok(Envelope { usage: None }) => NOT_REPORTED,
        _ => INVALID_USAGE,
    }
}

fn append(buffer: &mut Vec<u8>, bytes: &[u8], limit: usize) {
    let needed = buffer.len() + bytes.len();
    if needed > buffer.capacity() {
        let capacity = (buffer.capacity() * 2).max(needed).min(limit);
        buffer.reserve_exact(capacity - buffer.len());
    }
    buffer.extend_from_slice(bytes);
}

#[derive(Deserialize)]
struct UsageEnvelope<'a> {
    #[serde(borrow)]
    usage: &'a RawValue,
    service_tier: Option<&'a str>,
}

// Retain only recognized billing classes, never arbitrary response text.
fn tier(value: Option<&str>) -> Option<&'static str> {
    [
        "auto",
        "default",
        "standard",
        "flex",
        "priority",
        "scale",
        "batch",
        "standard_only",
    ]
    .into_iter()
    .find(|t| Some(*t) == value)
}

pub(crate) fn reported(surface: Surface, body: &[u8]) -> Option<Units> {
    usage(surface, serde_json::from_slice(body).ok()?)
}

fn usage(surface: Surface, envelope: UsageEnvelope<'_>) -> Option<Units> {
    match surface {
        Surface::Messages => {
            let message = decode::<MessageUsage>(envelope.usage)?;
            let units = Units {
                tokens: Tokens {
                    input_tokens: message.input_tokens,
                    cache_read_input_tokens: message.cache_read_input_tokens,
                    cache_creation_input_tokens: message.cache_creation_input_tokens,
                    output_tokens: message.output_tokens,
                },
                cache_creation: message.cache_creation,
                service_tier: tier(message.service_tier.or(envelope.service_tier)),
                ..Default::default()
            };
            (!units
                .cache_creation
                .is_some_and(|c| !c.matches(units.tokens.cache_creation_input_tokens)))
            .then_some(units)
        }
        Surface::Chat | Surface::Responses => {
            let (total, output, details) = if surface == Surface::Chat {
                let v = decode::<ChatUsage>(envelope.usage)?;
                (
                    v.prompt_tokens,
                    v.completion_tokens,
                    v.prompt_tokens_details,
                )
            } else {
                let v = decode::<ResponseUsage>(envelope.usage)?;
                (v.input_tokens, v.output_tokens, v.input_tokens_details)
            };
            let details = details.unwrap_or_default();
            Some(Units {
                tokens: Tokens {
                    input_tokens: total
                        .checked_sub(details.cached_tokens)?
                        .checked_sub(details.cache_write_tokens)?,
                    cache_read_input_tokens: details.cached_tokens,
                    cache_creation_input_tokens: details.cache_write_tokens,
                    output_tokens: output,
                },
                service_tier: tier(envelope.service_tier),
                ..Default::default()
            })
        }
        _ => None,
    }
}

fn decode<'a, T: Deserialize<'a>>(raw: &'a RawValue) -> Option<T> {
    serde_json::from_str(raw.get()).ok()
}

#[derive(Deserialize)]
struct MessageUsage<'a> {
    input_tokens: u64,
    #[serde(default, deserialize_with = "or_default")]
    cache_read_input_tokens: u64,
    #[serde(default, deserialize_with = "or_default")]
    cache_creation_input_tokens: u64,
    cache_creation: Option<CacheCreation>,
    service_tier: Option<&'a str>,
    output_tokens: u64,
}

#[derive(Deserialize)]
struct MessageDelta {
    input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    cache_creation: Option<CacheCreation>,
    output_tokens: u64,
}

impl MessageDelta {
    fn apply(self, mut previous: Units) -> Option<Units> {
        let prior = previous.tokens;
        let next = Tokens {
            input_tokens: self.input_tokens.unwrap_or(prior.input_tokens),
            cache_read_input_tokens: self
                .cache_read_input_tokens
                .unwrap_or(prior.cache_read_input_tokens),
            cache_creation_input_tokens: self
                .cache_creation_input_tokens
                .unwrap_or(prior.cache_creation_input_tokens),
            output_tokens: self.output_tokens,
        };
        previous.tokens = next;
        previous.cache_creation = self.cache_creation.or(previous.cache_creation);
        (next.input_tokens >= prior.input_tokens
            && next.cache_read_input_tokens >= prior.cache_read_input_tokens
            && next.cache_creation_input_tokens >= prior.cache_creation_input_tokens
            && next.output_tokens >= prior.output_tokens
            && !previous
                .cache_creation
                .is_some_and(|c| !c.matches(next.cache_creation_input_tokens)))
        .then_some(previous)
    }
}

#[derive(Deserialize)]
struct ChatUsage {
    prompt_tokens: u64,
    prompt_tokens_details: Option<InputDetails>,
    completion_tokens: u64,
}

#[derive(Deserialize)]
struct ResponseUsage {
    input_tokens: u64,
    input_tokens_details: Option<InputDetails>,
    output_tokens: u64,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct InputDetails {
    #[serde(deserialize_with = "or_default")]
    cached_tokens: u64,
    #[serde(deserialize_with = "or_default")]
    cache_write_tokens: u64,
}

#[derive(Deserialize)]
struct EmbeddingUsage {
    prompt_tokens: Option<u64>,
    input_tokens: Option<u64>,
    total_tokens: Option<u64>,
}

impl EmbeddingUsage {
    fn units(self) -> Option<Units> {
        // An embeddings response contains vectors, so all usage is input.
        let input = self
            .prompt_tokens
            .or(self.input_tokens)
            .or(self.total_tokens)?;
        if self.input_tokens.is_some_and(|count| count != input)
            || self.total_tokens.is_some_and(|count| count != input)
        {
            return None;
        }
        Some(Tokens::text(input, 0).into())
    }
}

#[derive(Deserialize)]
struct ImageUsage {
    input_tokens: u64,
    output_tokens: u64,
    total_tokens: Option<u64>,
    input_tokens_details: Option<Modalities>,
    output_tokens_details: Option<Modalities>,
}

#[derive(Deserialize)]
struct Modalities {
    #[serde(default)]
    text_tokens: u64,
    #[serde(default)]
    image_tokens: u64,
}

impl ImageUsage {
    fn units(self) -> Option<Units> {
        // Without a breakdown, an image model's output is the image itself.
        let output = self.output_tokens_details.unwrap_or(Modalities {
            text_tokens: 0,
            image_tokens: self.output_tokens,
        });
        // Without a breakdown, a generation's input is its text prompt.
        let input = self.input_tokens_details.unwrap_or(Modalities {
            text_tokens: self.input_tokens,
            image_tokens: 0,
        });
        if input.text_tokens.checked_add(input.image_tokens) != Some(self.input_tokens)
            || output.text_tokens.checked_add(output.image_tokens) != Some(self.output_tokens)
            || self.total_tokens.is_some_and(|total| {
                self.input_tokens.checked_add(self.output_tokens) != Some(total)
            })
        {
            return None;
        }
        Some(Units {
            tokens: Tokens::text(input.text_tokens, output.text_tokens),
            image_input_tokens: Some(input.image_tokens),
            image_output_tokens: Some(output.image_tokens),
            ..Units::default()
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TranscriptionUsage {
    Duration {
        seconds: f64,
    },
    Tokens {
        input_tokens: u64,
        output_tokens: u64,
        total_tokens: Option<u64>,
        input_token_details: TranscriptionInput,
    },
}

#[derive(Deserialize)]
struct TranscriptionInput {
    text_tokens: Option<u64>,
    audio_tokens: Option<u64>,
}

impl TranscriptionUsage {
    fn units(self) -> Option<Units> {
        match self {
            Self::Duration { seconds } => {
                let milliseconds = (seconds * 1000.0).round();
                if !seconds.is_finite() || seconds < 0.0 || milliseconds >= u64::MAX as f64 {
                    return None;
                }
                Some(Units {
                    audio_duration_ms: Some(milliseconds as u64),
                    ..Units::default()
                })
            }
            Self::Tokens {
                input_tokens,
                output_tokens,
                total_tokens,
                input_token_details,
            } => {
                if let Some(total) = total_tokens
                    && input_tokens.checked_add(output_tokens) != Some(total)
                {
                    return None;
                }
                let audio = match input_token_details.audio_tokens {
                    Some(audio) => audio,
                    None => input_tokens.checked_sub(input_token_details.text_tokens?)?,
                };
                let text = input_tokens.checked_sub(audio)?;
                if input_token_details
                    .text_tokens
                    .is_some_and(|reported| reported != text)
                {
                    return None;
                }
                Some(Units {
                    tokens: Tokens::text(text, output_tokens),
                    audio_input_tokens: Some(audio),
                    ..Units::default()
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MESSAGE_EVENTS: &str = concat!(
        "event: message_start\r\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{",
        "\"input_tokens\":8,\"cache_read_input_tokens\":4,\"output_tokens\":1}}}\r\n\r\n",
        "event: message_delta\r\n",
        "data: {\"type\":\"message_delta\",\r\n",
        "data: \"usage\":{\"output_tokens\":5}}\r\n\r\n",
        "event: message_delta\r\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"input_tokens\":9,",
        "\"cache_creation_input_tokens\":2,\"output_tokens\":6}}\r\n\r\n",
    );

    const RESPONSE: &str = concat!(
        r#"{"usage":{"input_tokens":12,"output_tokens":5,"input_tokens_details":{"#,
        r#""cached_tokens":5,"cache_write_tokens":3}}}"#,
    );

    #[test]
    fn observes_anthropic_cumulative_stream_usage_at_message_stop() {
        let mut observer = NativeUsage::new(Surface::Messages, "text/event-stream; charset=utf-8");
        for byte in MESSAGE_EVENTS.as_bytes() {
            observer.feed(std::slice::from_ref(byte));
        }
        assert_eq!(observer.terminal(), None);
        observer.feed(b"event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n");
        assert_eq!(observer.finish(), None);
        observer.feed(b"\r");
        assert_eq!(observer.terminal(), Some(Units::from([9, 4, 2, 6])));
        observer.feed(b"\n");
        assert_eq!(observer.finish(), Some(Units::from([9, 4, 2, 6])));
    }

    #[test]
    fn observes_responses_terminal_usage_after_oversized_content_event() {
        for kind in [
            "response.completed",
            "response.incomplete",
            "response.failed",
        ] {
            let mut observer = NativeUsage::new(Surface::Responses, "text/event-stream");
            observer.feed(b"event: response.output_text.delta\ndata: ");
            observer.feed(&vec![b'x'; MAX_BUFFER_BYTES]);
            observer.feed(b"\n\n");
            let events = format!(
                "data: {{\"type\":\"response.created\",\"response\":{{}}}}\n\n\
                 data: {{\"type\":\"{kind}\",\"response\":{RESPONSE}}}\n\n"
            );
            for chunk in events.as_bytes().chunks(3) {
                observer.feed(chunk);
            }
            assert_eq!(observer.terminal(), Some(Units::from([4, 5, 3, 5])));
        }
    }

    #[test]
    fn reads_streamed_usage_next_to_a_repeated_large_output() {
        let long = "漢\\n\\\"A".repeat(1024 * 1024 / 8);
        let events = format!(
            "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":\
             {{\"output\":[{{\"result\":\"{long}\"}}],{}}}\n\n",
            &RESPONSE[1..]
        );
        assert!(events.len() > 2 * MAX_BUFFER_BYTES);
        for seed in 1..=5usize {
            let mut observer = NativeUsage::new(Surface::Responses, "text/event-stream");
            let (mut rest, mut n) = (events.as_bytes(), seed);
            while !rest.is_empty() {
                n = (n * 7919 + 13) % 65_521;
                let (chunk, tail) = rest.split_at((n + 1).min(rest.len()));
                observer.feed(chunk);
                rest = tail;
            }
            assert_eq!(observer.finish(), Some(Units::from([4, 5, 3, 5])));
        }
    }

    #[test]
    fn reads_buffered_json_only_at_clean_eof() {
        let mut observer = NativeUsage::new(Surface::Responses, "Application/JSON");
        for chunk in RESPONSE.as_bytes().chunks(3) {
            observer.feed(chunk);
        }
        assert_eq!(observer.terminal(), None);
        assert_eq!(observer.finish(), Some(Units::from([4, 5, 3, 5])));

        let mut observer = NativeUsage::new(Surface::Messages, "application/json");
        observer.feed(br#"{"usage":{"input_tokens":5,"output_tokens":3}}"#);
        assert_eq!(observer.finish(), Some(Units::from([5, 0, 0, 3])));
    }

    #[test]
    fn drops_usage_for_missing_invalid_or_oversized_data() {
        for raw in [
            br#"{"usage":null}"#.as_slice(),
            br#"{"usage":{"input_tokens":5}}"#,
            br#"{"usage":{"input_tokens":5,"output_tokens":1,"input_tokens_details":{"cached_tokens":4,"cache_write_tokens":2}}}"#,
        ] {
            let mut observer = NativeUsage::new(Surface::Responses, "application/json");
            observer.feed(raw);
            assert_eq!(observer.finish(), None);
        }

        let mut observer = NativeUsage::new(Surface::Responses, "application/json");
        observer.feed(&vec![b' '; MAX_BUFFER_BYTES]);
        observer.feed(RESPONSE.as_bytes());
        assert_eq!(observer.finish(), None);

        let mut observer = NativeUsage::new(Surface::Messages, "text/event-stream");
        observer.feed(MESSAGE_EVENTS.as_bytes());
        observer.feed(b"event: error\ndata: {\"type\":\"error\"}\n\n");
        observer.feed(b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn reads_embedding_usage_from_a_large_batch() {
        let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
        observer.feed(br#"{"data":[{"embedding":["#);
        let vector = "0.1234567890123456,".repeat(32 * 1024);
        assert!(vector.len() > MAX_BUFFER_BYTES);
        for chunk in vector.as_bytes().chunks(64 * 1024) {
            observer.feed(chunk);
        }
        observer.feed(br#"0]}],"usage":{"prompt_tokens":53,"total_tokens":53}}"#);
        assert_eq!(observer.finish(), Some(Units::from([53, 0, 0, 0])));

        let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
        observer.feed(br#"{"usage":{"prompt_tokens":8,"input_tokens":9}}"#);
        assert_eq!(observer.finish(), None);

        let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
        observer.feed(br#"{"usage":{"total_tokens":53}}"#);
        assert_eq!(observer.finish(), Some(Units::from([53, 0, 0, 0])));
    }

    #[test]
    fn reads_transcription_duration_without_allocating_transcript_text() {
        let mut observer = NativeUsage::new(Surface::Transcriptions, "application/json");
        observer.feed(br#"{"text":"hello\nworld","usage":{"type":"duration","seconds":1.147813}}"#);
        assert!(observer.has_transcript());
        assert_eq!(
            observer.finish(),
            Some(Units {
                audio_duration_ms: Some(1148),
                ..Units::default()
            })
        );
        assert_eq!(observer.terminal(), None);

        let mut observer = NativeUsage::new(Surface::Transcriptions, "application/json");
        observer.feed(br#"{"text":"hello""#);
        assert!(!observer.has_transcript());
        observer.feed(b"}");
        assert!(observer.has_transcript());
        assert_eq!(observer.finish(), None);

        let mut observer = NativeUsage::new(Surface::Transcriptions, "application/json");
        observer.feed(br#"{"text":42}"#);
        assert!(!observer.has_transcript());
    }

    #[test]
    fn reads_image_usage_after_megabytes_of_base64_and_escaped_text() {
        let mut observer = NativeUsage::new(Surface::Images, "application/json");
        let prompt = format!("{}\\\"\\u00e9\\ud83d\\ude00 é ", "\\\"x".repeat(200));
        observer.feed(
            format!(r#"{{"data":[{{"revised_prompt":"{prompt}{prompt}","b64_json":""#).as_bytes(),
        );
        for _ in 0..64 {
            observer.feed(&[b'A'; 64 * 1024]);
        }
        let usage = r#"{"input_tokens":12,"output_tokens":20,"total_tokens":32,"input_tokens_details":{"text_tokens":9,"image_tokens":3}}"#;
        for chunk in format!(r#"=="}}],"usage":{usage}}}"#).as_bytes().chunks(5) {
            observer.feed(chunk);
        }
        assert_eq!(
            observer.finish(),
            Some(Units {
                tokens: Tokens::text(9, 0),
                image_input_tokens: Some(3),
                image_output_tokens: Some(20),
                ..Units::default()
            })
        );
    }

    #[test]
    fn image_usage_without_breakdowns_is_text_in_and_image_out() {
        let mut observer = NativeUsage::new(Surface::Images, "application/json");
        observer
            .feed(br#"{"data":[],"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}"#);
        assert_eq!(
            observer.finish(),
            Some(Units {
                tokens: Tokens::text(5, 0),
                image_input_tokens: Some(0),
                image_output_tokens: Some(2),
                ..Units::default()
            })
        );
    }

    fn trimmed(chunks: &[&[u8]]) -> Option<Vec<u8>> {
        let mut trimmer = LongStringTrimmer::default();
        let mut buffer = Vec::new();
        for chunk in chunks {
            if !trimmer.feed(&mut buffer, chunk) {
                return None;
            }
        }
        Some(buffer)
    }

    #[test]
    fn trimming_is_independent_of_chunking_and_keeps_valid_json() {
        let cjk = "漢字かな".repeat(100_000);
        let long_escapes = format!("{}\\ud83d\\ude00\\\"\\u00e9 tail", "x".repeat(300));
        let escapes_at_limit = format!("{}\\ud83d\\ude00{}", "y".repeat(255), "z".repeat(300));
        let mut documents = vec![
            format!(r#"{{"a":"{cjk}","usage":{{"n":1}}}}"#),
            format!(r#"{{"b":["{long_escapes}","{escapes_at_limit}"],"k\"ey":"short"}}"#),
            format!(r#"[{}"é{}"]"#, "\"\",".repeat(3), "é".repeat(400)),
        ];
        // Pseudo-random documents mixing escapes, multibyte text and plain bytes.
        let mut seed = 0x9e37_79b9_u32;
        let pieces = [
            "a",
            "\\\"",
            "\\\\",
            "\\u00e9",
            "\\ud83d\\ude00",
            "é",
            "漢",
            "😀",
            "\\n",
        ];
        for _ in 0..200 {
            let mut text = String::from("{\"s\":\"");
            for _ in 0..(seed % 400) {
                seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                text.push_str(pieces[(seed >> 16) as usize % pieces.len()]);
            }
            text.push_str("\",\"usage\":{\"n\":2}}");
            documents.push(text);
        }
        for document in &documents {
            let bytes = document.as_bytes();
            serde_json::from_slice::<serde_json::Value>(bytes).expect("valid test document");
            let whole = trimmed(&[bytes]).unwrap();
            let single: Vec<&[u8]> = bytes.chunks(1).collect();
            assert_eq!(trimmed(&single).unwrap(), whole);
            let original: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            let kept: serde_json::Value = serde_json::from_slice(&whole).expect("trimmed JSON");
            assert!(whole.len() <= bytes.len());
            if let Some(usage) = original.get("usage") {
                assert_eq!(&kept["usage"], usage);
            }
        }
        // The all-CJK string is cut, so its 1.2 MB never fill the buffer.
        assert!(trimmed(&[documents[0].as_bytes()]).unwrap().len() < 400);
    }

    #[test]
    fn drops_inconsistent_or_incomplete_image_usage() {
        for usage in [
            r#"{"input_tokens":5,"output_tokens":2,"input_tokens_details":{"text_tokens":4}}"#,
            r#"{"input_tokens":5,"output_tokens":2,"total_tokens":8,"input_tokens_details":{"text_tokens":5}}"#,
            r#"{"input_tokens":5,"output_tokens":2,"input_tokens_details":{"text_tokens":5},"output_tokens_details":{"image_tokens":1}}"#,
        ] {
            let mut observer = NativeUsage::new(Surface::Images, "application/json");
            observer.feed(format!(r#"{{"data":[],"usage":{usage}}}"#).as_bytes());
            assert_eq!(observer.finish(), None, "{usage}");
        }
        let mut observer = NativeUsage::new(Surface::Images, "text/event-stream");
        observer
            .feed(br#"{"usage":{"input_tokens":0,"output_tokens":0,"input_tokens_details":{}}}"#);
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn reads_transcription_token_modalities_at_stream_end() {
        let mut observer = NativeUsage::new(Surface::Transcriptions, "text/event-stream");
        let data = concat!(
            "data: {\"type\":\"transcript.text.delta\",\"delta\":\"hello\"}\n\n",
            "data: {\"type\":\"transcript.text.done\",\"usage\":{\"type\":\"tokens\",",
            "\"input_tokens\":14,\"output_tokens\":5,\"total_tokens\":19,",
            "\"input_token_details\":{\"text_tokens\":2,\"audio_tokens\":12}}}\n\n",
        );
        for chunk in data.as_bytes().chunks(7) {
            observer.feed(chunk);
        }
        assert_eq!(
            observer.terminal(),
            Some(Units {
                tokens: Tokens::text(2, 5),
                audio_input_tokens: Some(12),
                ..Units::default()
            })
        );

        let mut observer = NativeUsage::new(Surface::Transcriptions, "application/json");
        observer.feed(br#"{"usage":{"type":"tokens","input_tokens":5,"output_tokens":2}}"#);
        assert_eq!(observer.finish(), None);
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;

    #[test]
    fn seeded_sse_partitions_keep_terminals_and_errors() {
        let cases = [
            (
                Surface::Chat,
                "data: {\"usage\":null,\"choices\":[{\"delta\":{\"content\":\"🎨\"}}]}\r\n\r\ndata: {\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":2}}\n\n",
                "data: [DONE]\n\n",
                Some(Units::from([9, 0, 0, 2])),
                false,
            ),
            (
                Surface::Chat,
                "data: {\"usage\":null}\n\n",
                "data: [DONE]\n\n",
                None,
                false,
            ),
            (
                Surface::Chat,
                "data: {\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":2}}\n\n",
                "data: {\"error\":{\"message\":\"interrupted\"}}\n\n",
                None,
                true,
            ),
            (
                Surface::Messages,
                ": keepalive\r\n\r\nevent: ping\r\ndata: {}\r\n\r\nevent: message_start\ndata: {\"type\":\"message_start\",\ndata: \"message\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":8}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                Some(Units::from([3, 0, 0, 8])),
                false,
            ),
            (
                Surface::Messages,
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{}}\n\n",
                "event: error\ndata: {\"type\":\"error\"}\n\n",
                None,
                true,
            ),
            (
                Surface::Messages,
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{}}\n\n",
                "data: {\"type\":\"error\"}\n\n",
                None,
                true,
            ),
            (
                Surface::Messages,
                "event: ping\ndata: {}\n\n",
                "event: error\ndata: {\"type\":\"error\"}\n\n",
                None,
                true,
            ),
            (
                Surface::Responses,
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Å\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":7}}}\r\n\r\n",
                Some(Units::from([5, 0, 0, 7])),
                false,
            ),
            (
                Surface::Transcriptions,
                "data: {\"type\":\"transcript.text.delta\",\"delta\":\"hi\"}\n\n",
                "data: {\"type\":\"transcript.text.done\",\"usage\":{\"type\":\"duration\",\"seconds\":2.5}}\n\n",
                Some(Units {
                    audio_duration_ms: Some(2500),
                    ..Default::default()
                }),
                false,
            ),
        ];
        for (surface, prefix, end, units, failed) in cases {
            for seed in 1..=100u32 {
                let mut observer = NativeUsage::new(surface, "text/event-stream");
                let mut n = seed;
                for data in [prefix, end] {
                    assert_eq!(observer.terminal(), None);
                    let mut rest = data.as_bytes();
                    while !rest.is_empty() {
                        n = n.wrapping_mul(1664525).wrapping_add(1013904223);
                        let len = (1 + (n as usize % 15)).min(rest.len());
                        observer.feed(&rest[..len]);
                        rest = &rest[len..];
                    }
                }
                assert_eq!(observer.finish(), units, "{surface:?} seed {seed}");
                assert_eq!(observer.stream_failed(), failed);
            }
        }
    }

    #[test]
    fn shared_billing_decoder_is_stricter_than_legacy_responses() {
        for (total, read, write, expected) in [
            (0, 0, 0, Some(0)),
            (4, 4, 0, Some(0)),
            (9, 5, 1, Some(3)),
            (6, 5, 2, None),
        ] {
            let chat = serde_json::json!({"usage":{"prompt_tokens":total,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":read,"cache_write_tokens":write}}});
            let responses = serde_json::json!({"usage":{"input_tokens":total,"output_tokens":2,"input_tokens_details":{"cached_tokens":read,"cache_write_tokens":write}}});
            let left = reported(Surface::Chat, chat.to_string().as_bytes());
            assert_eq!(
                left,
                reported(Surface::Responses, responses.to_string().as_bytes())
            );
            assert_eq!(left.map(|u| u.tokens.input_tokens), expected);
        }
        for (surface, body, input) in [
            (
                Surface::Messages,
                r#"{"usage":{"input_tokens":4,"output_tokens":2,"cache_read_input_tokens":null,"cache_creation_input_tokens":null}}"#,
                4,
            ),
            (
                Surface::Chat,
                r#"{"usage":{"prompt_tokens":4,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":null,"cache_write_tokens":null}}}"#,
                4,
            ),
            (
                Surface::Responses,
                r#"{"usage":{"input_tokens":4,"output_tokens":2,"input_tokens_details":{"cached_tokens":null}}}"#,
                4,
            ),
        ] {
            let expected = Units::from([input, 0, 0, 2]);
            assert_eq!(reported(surface, body.as_bytes()), Some(expected));
            // Only the optional cache counters may be null.
            let required = body.replace(":4", ":null");
            assert_eq!(reported(surface, required.as_bytes()), None);
        }
        let good=br#"{"usage":{"input_tokens":1,"output_tokens":3,"cache_creation_input_tokens":9,"cache_creation":{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":7},"service_tier":"standard"}}"#;
        let measured = reported(Surface::Messages, good).unwrap();
        assert_eq!(
            measured.cache_creation.unwrap().ephemeral_1h_input_tokens,
            7
        );
        assert_eq!(measured.service_tier, Some("standard"));
        let bad = String::from_utf8_lossy(good).replace(":9", ":8");
        assert_eq!(reported(Surface::Messages, bad.as_bytes()), None);
    }

    #[test]
    fn long_strings_are_not_held_to_read_the_usage_after_them() {
        // 384 vectors of 1536 values, as the OpenAI SDKs request them.
        let vector = "AbC+/9".repeat(8192 / 6);
        let rows = (0..384)
            .map(|n| format!(r#"{{"object":"embedding","index":{n},"embedding":"{vector}"}}"#))
            .collect::<Vec<_>>();
        let batch = format!(
            r#"{{"object":"list","data":[{}],"model":"text-embedding-3-large","usage":{{"prompt_tokens":62,"total_tokens":62}}}}"#,
            rows.join(",")
        );
        assert!(batch.len() > 3 * 1000 * 1000);
        let text = r#"an escaped \"word\" · "#.repeat(1024 * 1024 / 20);
        let chat = format!(
            r#"{{"choices":[{{"message":{{"content":"{text}"}}}}],"usage":{{"prompt_tokens":9,"completion_tokens":2}}}}"#
        );
        assert!(chat.len() > 1024 * 1024);
        for (surface, body, units) in [
            (Surface::Embeddings, &batch, [62, 0, 0, 0]),
            (Surface::Chat, &chat, [9, 0, 0, 2]),
        ] {
            for (size, length) in [(7, None), (8191, Some(body.len() as u64))] {
                let mut observer = NativeUsage::new(surface, "application/json");
                assert_eq!(observer.reservation(length), Some(FIRST_RESERVATION));
                for chunk in body.as_bytes().chunks(size) {
                    observer.feed(chunk);
                }
                assert!(observer.held() < 64 * 1024, "{}", observer.held());
                assert_eq!(observer.finish(), Some(Units::from(units)), "{surface:?}");
            }
        }
        // An answer that ends inside a vector has no usage.
        let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
        observer.feed(&batch.as_bytes()[..1000]);
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn inspect_large_embedding_without_materializing_the_vector() {
        let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
        let line = "1.25e-06,".repeat(4096);
        observer.feed(br#"{"data":[{"embedding":["#);
        for _ in 0..120 {
            observer.feed(line.as_bytes());
        }
        observer.feed(br#"-1]}],"usage":{"prompt_tokens":62}}"#);
        assert_eq!(observer.finish(), Some(Units::from([62, 0, 0, 0])));
        assert!(matches!(observer.body,Body::Embeddings(ref buf,_) if buf.capacity()<2048));
        for malformed in ["1,", "1 2", "-1.e+6", "0,,0", "01", "1.5e", "1", "1,+2"] {
            let mut observer = NativeUsage::new(Surface::Embeddings, "application/json");
            observer.feed(b"{\"data\":[");
            observer.feed(malformed.as_bytes());
            if malformed != "1" {
                observer.feed(b"],\"usage\":{\"prompt_tokens\":62}}");
            }
            assert_eq!(observer.finish(), None, "{malformed}");
        }
    }
}
