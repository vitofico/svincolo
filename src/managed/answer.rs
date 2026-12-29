//! Provider answer decoding. Client-facing legacy defaults remain distinct
//! from the strict billing parser used by managed and raw requests.
use super::{Failure, ManagedDialect, Tokens, protocol};
use crate::native_usage::or_default;
use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, header},
    response::Response,
};
use serde::Deserialize;
use serde_json::{Value, json};

impl Tokens {
    pub(super) fn json(&self) -> Value {
        let prompt = self
            .input_tokens
            .saturating_add(self.cache_read_input_tokens)
            .saturating_add(self.cache_creation_input_tokens);
        json!({
            "prompt_tokens": prompt, "completion_tokens":self.output_tokens,
            "total_tokens":prompt.saturating_add(self.output_tokens),
            "prompt_tokens_details":{"cached_tokens": self.cache_read_input_tokens},
        })
    }
}

#[derive(Deserialize)]
struct NativeAnswer {
    id: String,
    model: String,
    content: Vec<NativeBlock>,
    stop_reason: String,
    #[serde(default, deserialize_with = "or_default")]
    usage: Tokens,
}

#[derive(Deserialize)]
struct NativeBlock {
    #[serde(rename = "type")]
    kind: String,
    text: Option<String>,
}

#[derive(Deserialize)]
struct ChatAnswer {
    id: String,
    model: String,
    created: Option<u64>,
    choices: Vec<ChatChoice>,
    usage: Option<LegacyChatUsage>,
}

#[derive(Deserialize)]
struct ChatChoice {
    finish_reason: String,
    message: ChatMessage,
}

#[derive(Deserialize)]
struct ChatMessage {
    content: Option<String>,
    refusal: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct LegacyChatUsage {
    #[serde(deserialize_with = "or_default")]
    prompt_tokens: u64,
    #[serde(deserialize_with = "or_default")]
    completion_tokens: u64,
    prompt_tokens_details: Option<CachedTokens>,
}

#[derive(Deserialize)]
struct CachedTokens {
    #[serde(default, deserialize_with = "or_default")]
    cached_tokens: u64,
}

pub(super) struct Answer {
    id: String,
    model: String,
    created: Option<u64>,
    pub(super) text: String,
    refusal: Option<String>,
    pub(super) finish_reason: &'static str,
    pub(super) usage: Tokens,
}

impl Answer {
    pub(super) fn decode(dialect: ManagedDialect, raw: &[u8]) -> Result<Self, Failure> {
        if dialect == ManagedDialect::Anthropic {
            let answer: NativeAnswer = serde_json::from_slice(raw).map_err(|_| protocol())?;
            let finish_reason = match answer.stop_reason.as_str() {
                "end_turn" | "stop_sequence" => "stop",
                "max_tokens" | "model_context_window_exceeded" => "length",
                "refusal" => "content_filter",
                _ => return Err(protocol()),
            };
            let text = answer
                .content
                .into_iter()
                .filter(|part| part.kind == "text")
                .filter_map(|part| part.text)
                .collect::<String>();
            let (text, refusal) = if finish_reason == "content_filter" {
                (String::new(), Some(text))
            } else {
                (text, None)
            };
            return Ok(Self {
                id: answer.id,
                model: answer.model,
                created: None,
                text,
                refusal,
                finish_reason,
                usage: answer.usage,
            });
        }

        let mut answer: ChatAnswer = serde_json::from_slice(raw).map_err(|_| protocol())?;
        if answer.choices.len() != 1 {
            return Err(protocol());
        }
        let choice = answer.choices.pop().expect("one managed completion choice");
        let refusal = choice.message.refusal.filter(|text| !text.is_empty());
        let finish_reason = match (refusal.is_some(), choice.finish_reason.as_str()) {
            (true, _) | (_, "content_filter") => "content_filter",
            (false, "stop") => "stop",
            (false, "length") => "length",
            _ => return Err(protocol()),
        };
        let text = if finish_reason == "content_filter" {
            String::new()
        } else {
            choice.message.content.ok_or_else(protocol)?
        };
        let usage = answer.usage.unwrap_or_default();
        let cached = usage
            .prompt_tokens_details
            .map_or(0, |details| details.cached_tokens)
            .min(usage.prompt_tokens);
        Ok(Self {
            id: answer.id,
            model: answer.model,
            created: answer.created,
            text,
            refusal,
            finish_reason,
            usage: Tokens {
                input_tokens: usage.prompt_tokens - cached,
                cache_read_input_tokens: cached,
                cache_creation_input_tokens: 0,
                output_tokens: usage.completion_tokens,
            },
        })
    }

    pub(super) fn response(
        &self,
        content: Option<&str>,
        usage: Tokens,
        upstream_headers: &HeaderMap,
    ) -> Response {
        let created = self.created.unwrap_or_else(super::timestamp_s);
        let body = json!({
            "id":self.id, "model":self.model, "object":"chat.completion", "created":created,
            "choices":[{"index":0, "finish_reason":self.finish_reason,
                "message":{"role":"assistant", "content":content, "refusal":self.refusal}}],
            "usage":usage.json(),
        });
        let mut response = Response::new(Body::from(body.to_string()));
        for (name, value) in upstream_headers {
            if matches!(name.as_str(), "request-id" | "x-request-id")
                || name.as_str().starts_with("anthropic-ratelimit-")
                || name.as_str().starts_with("x-ratelimit-")
            {
                response.headers_mut().append(name, value.clone());
            }
        }
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }
}
