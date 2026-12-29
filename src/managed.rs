mod answer;
mod openai_schema;
use crate::native_usage::{self, Tokens, Units};
use answer::Answer;

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    body::{Body, Bytes},
    http::StatusCode,
    response::Response,
};
use futures_util::StreamExt;
use jsonschema::{PatternOptions, Validator};
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::{
    config::{ManagedDialect, ManagedSettings, StructuredMode},
    queue::Dispatch,
    upstream::{self, Failure, OutboundBody, Target},
};

const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_REPAIR_TEXT: usize = 32 * 1024;
pub const WORK_RESERVATION: u32 = 4 * 1024 * 1024;

/// Optional parameters of the Chat Completions API. A null leaves them unset.
const OPTIONAL: [&str; 32] = [
    "audio",
    "frequency_penalty",
    "function_call",
    "functions",
    "logit_bias",
    "logprobs",
    "max_completion_tokens",
    "max_tokens",
    "metadata",
    "modalities",
    "n",
    "parallel_tool_calls",
    "prediction",
    "presence_penalty",
    "prompt_cache_key",
    "reasoning_effort",
    "response_format",
    "safety_identifier",
    "seed",
    "service_tier",
    "stop",
    "store",
    "stream",
    "stream_options",
    "temperature",
    "tool_choice",
    "tools",
    "top_logprobs",
    "top_p",
    "user",
    "verbosity",
    "web_search_options",
];

pub struct Prepared {
    request: Value,
    dialect: ManagedDialect,
    native_schema: Option<Value>,
    validation: Validation,
    modes: Vec<Option<StructuredMode>>,
    validation_retries: u8,
    pub dropped_params: Vec<&'static str>,
}

enum Validation {
    Plain,
    Object,
    Schema {
        original: Value,
        validator: Box<Validator>,
    },
}

#[derive(Default)]
pub struct Report {
    pub attempts: u8,
    pub known_attempts: u8,
    pub mode: Option<StructuredMode>,
    pub usage: Tokens,
    measured: Vec<Attempt>,
}

#[derive(Clone, Copy)]
pub struct Attempt {
    pub timestamp_s: u64,
    pub mode: &'static str,
    pub units: Option<Units>,
}

fn timestamp_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl Report {
    pub fn attempt(&self, index: usize) -> Attempt {
        // A failure or cancellation can occur after dispatch but before decode.
        self.measured
            .get(index)
            .copied()
            .unwrap_or_else(|| self.observation(None))
    }

    fn observation(&self, units: Option<Units>) -> Attempt {
        Attempt {
            timestamp_s: timestamp_s(),
            mode: self.mode.map_or("plain", StructuredMode::as_str),
            units,
        }
    }

    fn record_usage(&mut self, dialect: ManagedDialect, raw: &[u8]) {
        let units = native_usage::reported(dialect.upstream_surface(), raw);
        if let Some(measured) = units {
            self.known_attempts += 1;
            self.usage.add(measured.tokens);
        }
        self.measured.push(self.observation(units));
    }
}

pub struct ManagedError {
    pub failure: Failure,
    pub details: Option<Value>,
}

impl From<Failure> for ManagedError {
    fn from(failure: Failure) -> Self {
        Self {
            failure,
            details: None,
        }
    }
}

pub fn prepare(body: &[u8], model: &str, settings: &ManagedSettings) -> Result<Prepared, Failure> {
    if body.len() > MAX_BODY_BYTES {
        return Err(too_large());
    }
    let mut input: Map<String, Value> = serde_json::from_slice(body).map_err(|_| unsupported())?;
    // Typed clients send null for the options they leave unset.
    input.retain(|name, value| !value.is_null() || !OPTIONAL.contains(&name.as_str()));
    if input.remove("stream").is_some_and(|stream| stream != false) {
        return Err(capability(STREAM));
    }
    for (field, message) in [
        ("tools", TOOLS),
        ("tool_choice", TOOL_CHOICE),
        ("functions", FUNCTIONS),
        ("function_call", FUNCTION_CALL),
    ] {
        if input.contains_key(field) {
            return Err(capability(message));
        }
    }
    if input.remove("n").is_some_and(|n| n != 1) {
        return Err(invalid(N_COUNT));
    }
    input.remove("model");
    let validation = parse_format(input.remove("response_format"))?;
    // SDKs replay the router's own answers, which carry refusal: null.
    for message in input
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
    {
        message.retain(|_, value| !value.is_null());
    }
    let dialect = settings.dialect;
    let native_schema = if settings.structured_modes.contains(&StructuredMode::Native)
        && let Validation::Schema { original, .. } = &validation
    {
        match dialect {
            ManagedDialect::Anthropic if native_schema(original) => Some(original.clone()),
            ManagedDialect::Openai => openai_schema::strict(original),
            ManagedDialect::Ollama => Some(original.clone()),
            _ => None,
        }
    } else {
        None
    };
    let modes: Vec<_> = if matches!(&validation, Validation::Plain) {
        vec![None]
    } else {
        settings
            .structured_modes
            .iter()
            .copied()
            .filter(|mode| *mode == StructuredMode::Prompt || native_schema.is_some())
            .map(Some)
            .collect()
    };
    if modes.is_empty() {
        return Err(capability(
            "This route has no mode for the requested output.",
        ));
    }
    let modern = input.remove("max_completion_tokens");
    let legacy = input.remove("max_tokens");
    if modern.is_some() && legacy.is_some() && modern != legacy {
        return Err(invalid(TOKEN_CONFLICT));
    }
    let limit_error = if modern.is_some() {
        MAX_COMPLETION
    } else {
        MAX_LEGACY
    };
    let max_tokens = match modern.or(legacy) {
        Some(value) => value
            .as_u64()
            .filter(|value| (1..=32768).contains(value))
            .ok_or_else(|| invalid(limit_error))?,
        None => u64::from(settings.default_max_tokens),
    };
    let (request, dropped_params) = match dialect {
        ManagedDialect::Anthropic => anthropic_request(input, model, max_tokens)?,
        ManagedDialect::Openai | ManagedDialect::Ollama | ManagedDialect::Compatible => (
            chat_request(input, model, max_tokens, settings)?,
            Vec::new(),
        ),
    };
    Ok(Prepared {
        request,
        dialect,
        native_schema,
        validation,
        modes,
        validation_retries: settings.validation_retries,
        dropped_params,
    })
}

fn anthropic_request(
    mut input: Map<String, Value>,
    model: &str,
    max_tokens: u64,
) -> Result<(Value, Vec<&'static str>), Failure> {
    let (system, messages) = translate_messages(input.remove("messages"))?;
    let mut request = json!({"model": model, "max_tokens": max_tokens, "messages": messages});
    if !system.is_empty() {
        request["system"] = Value::String(system);
    }
    if let Some(stop) = input.remove("stop") {
        request["stop_sequences"] = match stop {
            Value::String(_) => Value::Array(vec![stop]),
            Value::Array(ref values) if values.iter().all(Value::is_string) => stop,
            _ => return Err(unsupported()),
        };
    }
    let mut dropped_params = Vec::new();
    if let Some(effort) = input.remove("reasoning_effort") {
        match effort.as_str() {
            Some("low" | "medium" | "high" | "xhigh" | "max") => {
                request["output_config"] = json!({"effort": effort})
            }
            Some("none" | "minimal") => dropped_params.push("reasoning_effort"),
            _ => return Err(unsupported()),
        }
    }
    for param in [
        "temperature",
        "top_p",
        "user",
        "seed",
        "frequency_penalty",
        "presence_penalty",
    ] {
        if input.remove(param).is_some() {
            dropped_params.push(param);
        }
    }
    if !input.is_empty() {
        return Err(unsupported());
    }
    Ok((request, dropped_params))
}

fn chat_request(
    mut input: Map<String, Value>,
    model: &str,
    max_tokens: u64,
    settings: &ManagedSettings,
) -> Result<Value, Failure> {
    let messages = input
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .ok_or_else(unsupported)?;
    let mut has_turn = false;
    for message in messages {
        let fields = message.as_object().ok_or_else(unsupported)?;
        if fields
            .keys()
            .any(|key| !matches!(key.as_str(), "role" | "content" | "name"))
        {
            return Err(capability(
                "Managed chat does not accept tool or extended message fields.",
            ));
        }
        let role = message["role"].as_str().ok_or_else(unsupported)?;
        if !matches!(role, "system" | "developer" | "user" | "assistant") {
            return Err(capability("Managed chat does not accept tool messages."));
        }
        has_turn |= matches!(role, "user" | "assistant");
        let content = &message["content"];
        let valid = content.is_string()
            || content.as_array().is_some_and(|parts| {
                parts.iter().all(|part| match part["type"].as_str() {
                    Some("text") => part["text"].is_string(),
                    Some("image_url") if role == "user" => part["image_url"]["url"].is_string(),
                    _ => false,
                })
            });
        if !valid {
            return Err(unsupported());
        }
    }
    if !has_turn
        || input.keys().any(|key| {
            !matches!(
                key.as_str(),
                "messages"
                    | "temperature"
                    | "top_p"
                    | "stop"
                    | "seed"
                    | "frequency_penalty"
                    | "presence_penalty"
                    | "user"
                    | "reasoning_effort"
            )
        })
    {
        return Err(unsupported());
    }
    input.insert("model".into(), model.into());
    let limit = settings
        .max_token_field
        .unwrap_or(if settings.dialect == ManagedDialect::Openai {
            "max_completion_tokens"
        } else {
            "max_tokens"
        });
    input.insert(limit.into(), max_tokens.into());
    Ok(Value::Object(input))
}

fn translate_messages(input: Option<Value>) -> Result<(String, Vec<Value>), Failure> {
    let Some(Value::Array(input)) = input else {
        return Err(unsupported());
    };
    let mut system = Vec::new();
    let mut messages = Vec::new();
    for mut message in input {
        if message.get("tool_calls").is_some() || message.get("function_call").is_some() {
            return Err(capability("Managed chat does not accept tool messages."));
        }
        let role = message["role"].as_str().ok_or_else(unsupported)?.to_owned();
        let content = message
            .get_mut("content")
            .map(Value::take)
            .ok_or_else(unsupported)?;
        match role.as_str() {
            "system" | "developer" => system.push(match content {
                Value::String(text) => text,
                Value::Array(parts) => parts
                    .iter()
                    .map(|part| {
                        if part["type"] == "text" {
                            part["text"].as_str().ok_or_else(unsupported)
                        } else {
                            Err(unsupported())
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .join("\n"),
                _ => return Err(unsupported()),
            }),
            "user" | "assistant" => messages.push(json!({
                "role": role, "content": translate_content(content, role == "user")?
            })),
            "tool" | "function" => {
                return Err(capability("Managed chat does not accept tool messages."));
            }
            _ => return Err(unsupported()),
        }
    }
    if messages.is_empty() {
        return Err(unsupported());
    }
    Ok((system.join("\n\n"), messages))
}

fn translate_content(content: Value, images_allowed: bool) -> Result<Value, Failure> {
    match content {
        Value::String(_) => Ok(content),
        Value::Array(parts) => parts
            .into_iter()
            .map(|part| match part["type"].as_str() {
                Some("text") if part["text"].is_string() => {
                    Ok(json!({"type":"text", "text":part["text"]}))
                }
                Some("image_url") if images_allowed => {
                    let url = part["image_url"]["url"].as_str().ok_or_else(unsupported)?;
                    let source = if let Some(data) = url.strip_prefix("data:") {
                        let (media, data) = data.split_once(";base64,").ok_or_else(unsupported)?;
                        if !matches!(
                            media,
                            "image/jpeg" | "image/png" | "image/gif" | "image/webp"
                        ) || data.is_empty()
                        {
                            return Err(unsupported());
                        }
                        json!({"type":"base64", "media_type":media, "data":data})
                    } else {
                        let parsed = reqwest::Url::parse(url).map_err(|_| unsupported())?;
                        if !matches!(parsed.scheme(), "http" | "https")
                            || !parsed.username().is_empty()
                            || parsed.password().is_some()
                        {
                            return Err(unsupported());
                        }
                        json!({"type":"url", "url":url})
                    };
                    Ok(json!({"type":"image", "source":source}))
                }
                _ => Err(unsupported()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        _ => Err(unsupported()),
    }
}

fn parse_format(format: Option<Value>) -> Result<Validation, Failure> {
    let Some(mut format) = format else {
        return Ok(Validation::Plain);
    };
    match format["type"].as_str() {
        Some("text") => Ok(Validation::Plain),
        Some("json_object") => Ok(Validation::Object),
        Some("json_schema") => {
            let original = format
                .pointer_mut("/json_schema/schema")
                .map(Value::take)
                .ok_or_else(|| schema_error(SCHEMA_MISSING))?;
            if original.to_string().len() > MAX_SCHEMA_BYTES {
                return Err(schema_error(SCHEMA_SIZE));
            }
            let validator = jsonschema::options()
                .offline()
                .should_validate_formats(true)
                .with_pattern_options(PatternOptions::fancy_regex().backtrack_limit(10_000))
                .build(&original)
                .map_err(|_| {
                    schema_error(if has_external_reference(&original) {
                        SCHEMA_REFERENCE
                    } else {
                        SCHEMA_COMPILE
                    })
                })?;
            Ok(Validation::Schema {
                original,
                validator: Box::new(validator),
            })
        }
        _ => Err(unsupported()),
    }
}

fn has_external_reference(value: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(name, item)| {
            (matches!(name.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                && item
                    .as_str()
                    .is_some_and(|reference| !reference.is_empty() && !reference.starts_with('#')))
                || has_external_reference(item)
        }),
        Value::Array(values) => values.iter().any(has_external_reference),
        _ => false,
    }
}

fn native_schema(schema: &Value) -> bool {
    let Some(schema) = schema.as_object() else {
        return false;
    };
    let is_object = schema.get("properties").is_some()
        || schema.get("type").is_some_and(|value| {
            value == "object"
                || value
                    .as_array()
                    .is_some_and(|types| types.iter().any(|value| value == "object"))
        });
    if is_object && schema.get("additionalProperties") != Some(&Value::Bool(false)) {
        return false;
    }
    schema.iter().all(|(key, value)| match key.as_str() {
        "properties" | "$defs" | "definitions" => value
            .as_object()
            .is_some_and(|children| children.values().all(native_schema)),
        "items" => native_schema(value),
        "allOf" | "anyOf" | "oneOf" => value
            .as_array()
            .is_some_and(|children| children.iter().all(native_schema)),
        "additionalProperties" => value == false,
        "type" | "required" | "$ref" | "enum" | "const" | "title" | "description" => true,
        _ => false,
    })
}

impl Prepared {
    /// Metadata only. Never return the input, schema, translated request or credentials.
    pub fn plan(&self, no_retry: bool) -> Value {
        let fallback =
            !no_retry && self.modes[0] == Some(StructuredMode::Native) && self.modes.len() > 1;
        let repairs = if no_retry || matches!(self.validation, Validation::Plain) {
            0
        } else {
            self.validation_retries
        };
        let modes = self
            .modes
            .iter()
            .take(1 + usize::from(fallback))
            .map(|mode| mode.map_or("plain", StructuredMode::as_str))
            .collect::<Vec<_>>();
        let field = if self.request.get("max_completion_tokens").is_some() {
            "max_completion_tokens"
        } else {
            "max_tokens"
        };
        json!({"api":self.dialect.upstream_surface().as_str(),"modes":modes,"max_attempts":modes.len()+usize::from(repairs),"token_field":field,"max_tokens":self.request[field],"dropped_params":self.dropped_params})
    }

    pub async fn run(
        mut self,
        target: &Target<'_>,
        admission: &mut Dispatch<'_>,
        no_retry: bool,
        report: &mut Report,
    ) -> Result<Response, ManagedError> {
        let mut mode_index = 0;
        let mut repairs = if no_retry { 0 } else { self.validation_retries };
        let mut usage = Tokens::default();
        loop {
            let mode = self.modes[mode_index];
            let body = self.encode(mode).map_err(|mut failure| {
                if report.attempts > 0 {
                    failure.reached = "true";
                }
                failure
            })?;
            report.mode = mode;
            let surface = self.dialect.upstream_surface();
            let prior_attempts = report.attempts;
            let response =
                upstream::forward(target, surface, body, admission, &mut report.attempts)
                    .await
                    .map_err(|mut failure| {
                        if prior_attempts > 0 && failure.reached == "false" {
                            failure.reached = "true";
                        }
                        failure
                    })?;
            let (parts, body) = response.into_parts();
            if !parts.status.is_success() {
                if !no_retry
                    && mode == Some(StructuredMode::Native)
                    && mode_index + 1 < self.modes.len()
                    && matches!(
                        parts.status,
                        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
                    )
                {
                    let body = read_answer(body, target.deadline).await?;
                    report.record_usage(self.dialect, &body);
                    if format_refusal(self.dialect, &body) {
                        mode_index += 1;
                        continue;
                    }
                    return Ok(Response::from_parts(parts, Body::from(body)));
                }
                return Ok(Response::from_parts(parts, body));
            }

            let raw = read_answer(body, target.deadline).await?;
            report.record_usage(self.dialect, &raw);
            let answer = Answer::decode(self.dialect, &raw)?;
            usage.add(answer.usage);
            let text = &answer.text;
            let finish_reason = answer.finish_reason;
            if finish_reason == "content_filter" {
                return Ok(answer.response(None, usage, &parts.headers));
            }
            let validated = if finish_reason == "length"
                && !matches!(&self.validation, Validation::Plain)
            {
                Err(json!({"message":"The provider reached its output limit."}))
            } else {
                self.validation.check(
                    text,
                    mode == Some(StructuredMode::Native) && self.dialect == ManagedDialect::Openai,
                )
            };
            match validated {
                Ok(content) => {
                    return Ok(answer.response(Some(&content), usage, &parts.headers));
                }
                Err(problem) if repairs > 0 && finish_reason == "stop" => {
                    repairs -= 1;
                    self.repair(text, &problem);
                }
                Err(problem) => {
                    return Err(ManagedError {
                        failure: reached(
                            StatusCode::BAD_GATEWAY,
                            "invalid_output",
                            "The provider answer did not match the requested output.",
                        ),
                        details: Some(json!({
                            "details": [problem],
                            "raw_output": truncate(text),
                            "finish_reason": finish_reason,
                            "usage": usage.json(),
                            "attempts": report.attempts,
                        })),
                    });
                }
            }
        }
    }

    fn encode(&self, mode: Option<StructuredMode>) -> Result<OutboundBody, Failure> {
        // Plain calls need no prompt, schema or repair mutation.
        let mut request = std::borrow::Cow::Borrowed(&self.request);
        match mode {
            Some(StructuredMode::Native) => {
                let request = request.to_mut();
                let schema = self
                    .native_schema
                    .as_ref()
                    .expect("native mode needs a schema");
                match self.dialect {
                    ManagedDialect::Anthropic => {
                        request["output_config"]["format"] =
                            json!({"type":"json_schema", "schema":schema});
                    }
                    ManagedDialect::Openai
                    | ManagedDialect::Ollama
                    | ManagedDialect::Compatible => {
                        request["response_format"] = json!({"type":"json_schema",
                            "json_schema":{"name":"svincolo_response", "strict":true, "schema":schema}
                        });
                    }
                }
            }
            Some(StructuredMode::Prompt) => {
                let request = request.to_mut();
                let mut instruction =
                    String::from("Return one JSON value without prose or code fences.");
                match &self.validation {
                    Validation::Schema { original, .. } => {
                        instruction.push_str(" It must match this JSON Schema:\n");
                        instruction.push_str(&original.to_string());
                    }
                    _ => instruction.push_str(" The value must be an object."),
                }
                if self.dialect == ManagedDialect::Anthropic {
                    let system = request["system"].as_str().unwrap_or_default();
                    request["system"] = Value::String(format!("{system}\n\n{instruction}"));
                } else {
                    request["messages"]
                        .as_array_mut()
                        .expect("validated chat messages")
                        .insert(0, json!({"role":"system","content":instruction}));
                }
            }
            None => {}
        }
        let body = serde_json::to_vec(&request).expect("serializing managed request");
        if body.len() > MAX_BODY_BYTES {
            return Err(too_large());
        }
        Ok(OutboundBody {
            len: body.len(),
            body: body.into(),
            rewritten: true,
        })
    }

    fn repair(&mut self, text: &str, problem: &Value) {
        let messages = self.request["messages"]
            .as_array_mut()
            .expect("translated messages");
        if !text.is_empty() {
            messages.push(json!({"role":"assistant", "content":truncate(text)}));
        }
        messages.push(json!({"role":"user","content":format!(
            "Your previous answer failed output validation. Correct this problem and return only valid JSON. Validation problem: {}", problem
        )}));
    }
}

async fn read_answer(body: Body, deadline: Instant) -> Result<Bytes, Failure> {
    let mut body = body.into_data_stream();
    let mut answer = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| {
            if Instant::now() >= deadline {
                Failure::timeout("true")
            } else {
                protocol()
            }
        })?;
        if chunk.len() > MAX_BODY_BYTES - answer.len() {
            return Err(Failure {
                message: "The provider answer exceeds the 1 MiB limit for managed chat.",
                ..protocol()
            });
        }
        answer.extend_from_slice(&chunk);
    }
    Ok(answer.into())
}

impl Validation {
    fn check(&self, text: &str, restore_optional: bool) -> Result<String, Value> {
        if matches!(self, Self::Plain) {
            return Ok(text.to_owned());
        }
        let text = text.trim();
        let text = text
            .strip_prefix("```json")
            .or_else(|| text.strip_prefix("```"))
            .and_then(|body| body.strip_suffix("```"))
            .map_or(text, str::trim);
        let mut instance: Value = serde_json::from_str(text)
            .map_err(|_| json!({"message":"The answer is not a JSON value."}))?;
        match self {
            Self::Object if !instance.is_object() => {
                return Err(json!({"message":"The answer is not a JSON object."}));
            }
            Self::Schema {
                original,
                validator,
            } => {
                if restore_optional {
                    openai_schema::restore_optional(original, &mut instance);
                }
                validator.validate(&instance).map_err(|error| {
                    json!({
                        "path": error.instance_path().to_string(),
                        "schema": error.schema_path().to_string(),
                        "message": "The value violates a schema constraint.",
                    })
                })?;
            }
            _ => {}
        }
        Ok(instance.to_string())
    }
}

fn format_refusal(dialect: ManagedDialect, bytes: &[u8]) -> bool {
    let Ok(body) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    let error = &body["error"];
    if error["type"] != "invalid_request_error" {
        return false;
    }
    if dialect != ManagedDialect::Anthropic {
        return dialect == ManagedDialect::Openai
            && error["param"].as_str().is_some_and(|param| {
                param == "response_format" || param.starts_with("response_format.")
            });
    }
    if error["param"]
        .as_str()
        .is_some_and(|param| matches!(param, "output_config.format" | "output_format"))
    {
        return true;
    }
    error["message"].as_str().is_some_and(|message| {
        message.contains("output_config.format") || message.contains("output_format")
    })
}

fn truncate(text: &str) -> &str {
    &text[..text.floor_char_boundary(MAX_REPAIR_TEXT.min(text.len()))]
}

fn local(status: StatusCode, code: &'static str, message: &'static str) -> Failure {
    Failure {
        status,
        code,
        message,
        reached: "false",
        retry_after: None,
    }
}

fn reached(status: StatusCode, code: &'static str, message: &'static str) -> Failure {
    Failure {
        status,
        code,
        message,
        reached: "true",
        retry_after: None,
    }
}

const STREAM: &str = "Managed chat requires stream=false.";
const TOOLS: &str = "Managed chat does not support tools.";
const TOOL_CHOICE: &str = "Managed chat does not support tool_choice.";
const FUNCTIONS: &str = "Managed chat does not support functions.";
const FUNCTION_CALL: &str = "Managed chat does not support function_call.";
const N_COUNT: &str = "Managed chat requires n=1.";
const TOKEN_CONFLICT: &str = "Use one token ceiling or provide matching values.";
const MAX_COMPLETION: &str = "max_completion_tokens must be an integer from 1 to 32768.";
const MAX_LEGACY: &str = "max_tokens must be an integer from 1 to 32768.";
const SCHEMA_MISSING: &str = "Provide a JSON Schema in response_format.json_schema.schema.";
const SCHEMA_SIZE: &str = "The serialized JSON Schema exceeds 65536 bytes.";
const SCHEMA_REFERENCE: &str = "Use offline references within the supplied JSON Schema.";
const SCHEMA_COMPILE: &str = "The requested JSON Schema could not be compiled offline.";

fn invalid(message: &'static str) -> Failure {
    local(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "unsupported_content",
        message,
    )
}

fn schema_error(message: &'static str) -> Failure {
    local(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "schema_invalid",
        message,
    )
}

/// Every path and detail is static, including on unknown or unsupported keys.
pub fn error_details(error: &Failure) -> Option<Value> {
    const SCHEMA: &str = "response_format.json_schema.schema";
    let (param, reason) = match error.message {
        N_COUNT => ("n", "single_answer"),
        STREAM => ("stream", "non_streaming_only"),
        TOOLS => ("tools", "unsupported"),
        TOOL_CHOICE => ("tool_choice", "unsupported"),
        FUNCTIONS => ("functions", "unsupported"),
        FUNCTION_CALL => ("function_call", "unsupported"),
        TOKEN_CONFLICT => ("max_completion_tokens", "conflicting_limits"),
        MAX_COMPLETION => ("max_completion_tokens", "out_of_range"),
        MAX_LEGACY => ("max_tokens", "out_of_range"),
        SCHEMA_MISSING => (SCHEMA, "schema_missing"),
        SCHEMA_SIZE => (SCHEMA, "schema_too_large"),
        SCHEMA_REFERENCE => (SCHEMA, "external_reference"),
        SCHEMA_COMPILE => (SCHEMA, "schema_compile_error"),
        _ => return None,
    };
    Some(json!({"param":param,"detail_code":reason}))
}

fn unsupported() -> Failure {
    local(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "unsupported_content",
        "The managed chat request uses unsupported content or fields.",
    )
}

fn capability(message: &'static str) -> Failure {
    local(StatusCode::NOT_FOUND, "capability_unavailable", message)
}

fn too_large() -> Failure {
    local(
        StatusCode::PAYLOAD_TOO_LARGE,
        "body_too_large",
        "The managed request exceeds the body limit.",
    )
}

fn protocol() -> Failure {
    reached(
        StatusCode::BAD_GATEWAY,
        "upstream_protocol_error",
        "The native provider returned an unusable response.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_accumulates_disjoint_counts_from_each_provider() {
        let mut report = Report::default();
        report.record_usage(
            ManagedDialect::Anthropic,
            br#"{"usage":{"input_tokens":4,"cache_read_input_tokens":2,
                "cache_creation_input_tokens":3,"output_tokens":1}}"#,
        );
        report.record_usage(
            ManagedDialect::Openai,
            br#"{"usage":{"prompt_tokens":8,"completion_tokens":5,
                "prompt_tokens_details":{"cached_tokens":5,"cache_write_tokens":2}}}"#,
        );
        report.record_usage(
            ManagedDialect::Anthropic,
            br#"{"usage":{"input_tokens":0,"output_tokens":0}}"#,
        );
        report.record_usage(
            ManagedDialect::Ollama,
            br#"{"usage":{"prompt_tokens":2,"completion_tokens":1}}"#,
        );
        assert_eq!(report.known_attempts, 4);
        assert_eq!(report.usage, Units::from([7, 7, 5, 7]).tokens);
    }

    #[test]
    fn report_counts_only_attempts_with_valid_usage() {
        let mut report = Report::default();
        for raw in [
            br#"{}"#.as_slice(),
            br#"{"usage":null}"#,
            br#"{"usage":{"prompt_tokens":5}}"#,
            br#"{"usage":{"prompt_tokens":5,"completion_tokens":-1}}"#,
            br#"{"usage":{"prompt_tokens":5,"completion_tokens":2,
                "prompt_tokens_details":{"cached_tokens":6}}}"#,
            br#"{"usage":{"prompt_tokens":5,"completion_tokens":2,
                "prompt_tokens_details":{"cached_tokens":3,"cache_write_tokens":3}}}"#,
        ] {
            report.record_usage(ManagedDialect::Openai, raw);
        }
        for raw in [
            br#"{"usage":{"output_tokens":2}}"#.as_slice(),
            br#"{"usage":{"input_tokens":5,"output_tokens":2,"cache_read_input_tokens":"3"}}"#,
        ] {
            report.record_usage(ManagedDialect::Anthropic, raw);
        }
        assert_eq!(report.known_attempts, 0);
        assert_eq!(report.usage, Tokens::default());
    }

    #[test]
    fn missing_openai_usage_still_returns_a_legacy_zero_usage_completion() {
        let raw = br#"{"id":"chat","model":"model","choices":[
            {"finish_reason":"stop","message":{"content":"ok"}}]}"#;
        let answer = Answer::decode(ManagedDialect::Openai, raw)
            .unwrap_or_else(|_| panic!("OpenAI completion should decode without usage"));
        assert_eq!(answer.text, "ok");
        assert_eq!(answer.usage.json()["total_tokens"], 0);
        assert!(native_usage::reported(ManagedDialect::Openai.upstream_surface(), raw).is_none());
    }
}

#[cfg(test)]
mod request_contract {
    use super::*;

    fn settings() -> ManagedSettings {
        ManagedSettings {
            dialect: ManagedDialect::Openai,
            structured_modes: vec![StructuredMode::Native, StructuredMode::Prompt],
            validation_retries: 1,
            default_max_tokens: 8192,
            max_token_field: None,
        }
    }

    fn input(fields: Value) -> Vec<u8> {
        let mut request = json!({"messages":[{"role":"user","content":"private sample"}]});
        request
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        request.to_string().into_bytes()
    }

    const DIALECTS: [ManagedDialect; 4] = [
        ManagedDialect::Openai,
        ManagedDialect::Anthropic,
        ManagedDialect::Ollama,
        ManagedDialect::Compatible,
    ];

    #[tokio::test]
    async fn own_answers_are_accepted_as_conversation_history() {
        let raw = br#"{"id":"chat","model":"model","choices":[
            {"finish_reason":"stop","message":{"content":"ok"}}]}"#;
        let answer = Answer::decode(ManagedDialect::Openai, raw).ok().unwrap();
        let response = answer.response(Some("ok"), answer.usage, &Default::default());
        let body = read_answer(response.into_body(), Instant::now()).await;
        let answer: Value = serde_json::from_slice(&body.ok().unwrap()).unwrap();
        let mut replayed = answer["choices"][0]["message"].clone();
        assert_eq!(replayed["refusal"], Value::Null);
        replayed["tool_calls"] = Value::Null;
        for dialect in DIALECTS {
            let settings = ManagedSettings {
                dialect,
                ..settings()
            };
            let history = |message: &Value| {
                input(json!({"messages":[{"role":"user","content":"hello"}, message]}))
            };
            let prepared = prepare(&history(&replayed), "pin", &settings).ok().unwrap();
            assert_eq!(
                prepared.request["messages"][1],
                json!({"role":"assistant","content":"ok"})
            );
            let mut tools = replayed.clone();
            tools["tool_calls"] = json!([]);
            assert!(prepare(&history(&tools), "pin", &settings).is_err());
        }
    }

    #[test]
    fn null_options_are_the_same_as_absent_ones() {
        let nulls = OPTIONAL.map(|name| (name.to_owned(), Value::Null));
        let nulls = input(Value::Object(nulls.into_iter().collect()));
        for dialect in DIALECTS {
            let settings = ManagedSettings {
                dialect,
                ..settings()
            };
            let plain = prepare(&input(json!({})), "pin", &settings).ok().unwrap();
            let prepared = prepare(&nulls, "pin", &settings).ok().unwrap();
            assert_eq!(prepared.request, plain.request);
            assert!(prepared.dropped_params.is_empty());
            for unknown in ["messages", "invented"] {
                let body = input(json!({unknown:null}));
                assert!(prepare(&body, "pin", &settings).is_err(), "{unknown}");
            }
        }
    }

    #[test]
    fn anthropic_drops_and_names_sampling_options_it_does_not_have() {
        let body = input(json!({"seed":7,"frequency_penalty":0.5,"presence_penalty":0.1}));
        for dialect in DIALECTS {
            let settings = ManagedSettings {
                dialect,
                ..settings()
            };
            let prepared = prepare(&body, "pin", &settings).ok().unwrap();
            let dropped = prepared.dropped_params;
            if dialect == ManagedDialect::Anthropic {
                assert_eq!(dropped, ["seed", "frequency_penalty", "presence_penalty"]);
                assert!(prepared.request.get("seed").is_none());
            } else {
                assert!(dropped.is_empty());
                assert_eq!(prepared.request["seed"], 7);
            }
        }
    }

    #[test]
    fn schemas_keep_the_callers_property_order() {
        let body = input(
            json!({"response_format":{"type":"json_schema","json_schema":{"schema":{
            "type":"object","additionalProperties":false,"required":["reasoning","answer"],
            "properties":{"reasoning":{"type":"string"},"answer":{"type":"string"}}}}}}),
        );
        for dialect in DIALECTS {
            let settings = ManagedSettings {
                dialect,
                ..settings()
            };
            let prepared = prepare(&body, "pin", &settings).ok().unwrap();
            for mode in prepared.modes.clone() {
                let encoded = prepared.encode(mode).ok().unwrap();
                let text = std::str::from_utf8(encoded.body.as_bytes().unwrap()).unwrap();
                let text = text.replace('\\', "");
                let place = |name: &str| text.find(name).unwrap();
                assert!(place("\"reasoning\":{") < place("\"answer\":{"));
                assert!(text.contains(r#"["reasoning","answer"]"#), "{text}");
            }
        }
    }

    #[test]
    fn missing_or_null_usage_details_do_not_discard_an_answer() {
        for details in [
            json!({}),
            json!({"audio_tokens":0}),
            json!({"cached_tokens":null}),
            Value::Null,
        ] {
            let raw = json!({"id":"chat","model":"model",
                "choices":[{"finish_reason":"stop","message":{"content":"ok"}}],
                "usage":{"prompt_tokens":5,"completion_tokens":2,"prompt_tokens_details":details}});
            let answer = Answer::decode(ManagedDialect::Openai, raw.to_string().as_bytes());
            let answer = answer.ok().unwrap();
            assert_eq!(answer.text, "ok");
            assert_eq!(answer.usage, Units::from([5, 0, 0, 2]).tokens);
        }
        for (usage, expected) in [
            (
                json!({"input_tokens":5,"output_tokens":2,"cache_read_input_tokens":null,"cache_creation_input_tokens":null}),
                [5, 0, 0, 2],
            ),
            (Value::Null, [0; 4]),
        ] {
            let raw = json!({"id":"message","model":"model","stop_reason":"end_turn",
                "content":[{"type":"text","text":"ok"}],"usage":usage});
            let answer = Answer::decode(ManagedDialect::Anthropic, raw.to_string().as_bytes());
            let answer = answer.ok().unwrap();
            assert_eq!(answer.text, "ok");
            assert_eq!(answer.usage, Units::from(expected).tokens);
        }
    }

    #[tokio::test]
    async fn an_oversized_answer_names_the_limit() {
        let body = Body::from(vec![b' '; MAX_BODY_BYTES + 1]);
        let failure = read_answer(body, Instant::now()).await.err().unwrap();
        assert_eq!(failure.code, "upstream_protocol_error");
        assert!(failure.message.contains("1 MiB"));
        let body = Body::from(vec![b' '; MAX_BODY_BYTES]);
        assert!(read_answer(body, Instant::now()).await.is_ok());
    }

    #[test]
    fn plain_encoding_preserves_body_and_uses_one_provider_limit() {
        for (dialect, field) in [
            (ManagedDialect::Openai, "max_completion_tokens"),
            (ManagedDialect::Anthropic, "max_tokens"),
            (ManagedDialect::Ollama, "max_tokens"),
        ] {
            let client = ManagedSettings {
                dialect,
                ..settings()
            };
            for kib in [64, 900] {
                let content = "x".repeat(kib * 1024);
                let body =
                    input(json!({"messages":[{"role":"user","content":content}], "max_tokens":10}));
                let prepared = prepare(&body, "pin", &client).ok().unwrap();
                let encoded = prepared.encode(None).ok().unwrap();
                let bytes = encoded.body.as_bytes().unwrap();
                assert_eq!(bytes, serde_json::to_vec(&prepared.request).unwrap());
                let json: Value = serde_json::from_slice(bytes).unwrap();
                assert_eq!(json[field], 10);
                assert!(
                    json.get("max_tokens").is_some() ^ json.get("max_completion_tokens").is_some()
                );
                assert_eq!(json["messages"][0]["content"], content);
            }
        }
    }

    #[test]
    fn preparation_errors_only_expose_whitelisted_parameters() {
        for (fields, param) in [
            (
                json!({"max_tokens":10,"max_completion_tokens":20}),
                "max_completion_tokens",
            ),
            (json!({"max_tokens":0}), "max_tokens"),
            (
                json!({"max_completion_tokens":32769}),
                "max_completion_tokens",
            ),
            (json!({"stream":true}), "stream"),
            (json!({"n":2}), "n"),
            (json!({"tools":[{"name":"private tool"}]}), "tools"),
            (json!({"tool_choice":"auto"}), "tool_choice"),
        ] {
            let error = prepare(&input(fields), "pin", &settings()).err().unwrap();
            let details = error_details(&error).unwrap();
            assert_eq!(details["param"], param);
            assert!(!details.to_string().contains("private"));
            assert_eq!(error.reached, "false");
        }
        for (schema, reason) in [
            (json!({}), "schema_missing"),
            (
                json!({"schema":{"description":"x".repeat(66000)}}),
                "schema_too_large",
            ),
            (
                json!({"schema":{"$ref":"https://example.invalid/private"}}),
                "external_reference",
            ),
            (
                json!({"schema":{"type":"not-valid"}}),
                "schema_compile_error",
            ),
        ] {
            let error = prepare(
                &input(json!({"response_format":{"type":"json_schema","json_schema":schema}})),
                "pin",
                &settings(),
            )
            .err()
            .unwrap();
            let details = error_details(&error).unwrap();
            assert_eq!(details["detail_code"], reason);
            assert_eq!(error.code, "schema_invalid");
            assert!(!details.to_string().contains("private"));
        }
    }

    #[test]
    fn plan_reflects_mode_sequence_repairs_and_compatible_limits() {
        let body = input(
            json!({"max_tokens":10,"max_completion_tokens":10,"response_format":{
            "type":"json_schema","json_schema":{"schema":{"type":"object","properties":{},"additionalProperties":false}}}}),
        );
        let p = prepare(&body, "pin", &settings()).ok().unwrap();
        assert_eq!(p.plan(false)["modes"], json!(["native", "prompt"]));
        assert_eq!(p.plan(false)["max_attempts"], 3);
        assert_eq!(p.plan(true)["modes"], json!(["native"]));
        assert_eq!(p.plan(true)["max_attempts"], 1);
        assert!(!p.plan(false).to_string().contains("private"));
        let mut compatible = settings();
        compatible.dialect = ManagedDialect::Compatible;
        compatible.structured_modes = vec![StructuredMode::Prompt];
        for field in ["max_tokens", "max_completion_tokens"] {
            compatible.max_token_field = Some(field);
            let p = prepare(&body, "pin", &compatible).ok().unwrap();
            assert_eq!(p.plan(false)["max_attempts"], 2);
            assert_eq!(p.plan(false)["token_field"], field);
            assert_eq!(p.request[field], 10);
        }
        let plain = prepare(&input(json!({})), "pin", &settings()).ok().unwrap();
        assert_eq!(plain.plan(false)["max_attempts"], 1);
        assert_eq!(plain.plan(false)["max_tokens"], 8192);
    }
}

#[cfg(test)]
mod multilingual {
    use super::*;

    #[test]
    fn managed_text_preserves_unicode_and_truncates_only_between_characters() {
        let text = "Résumé · cafe\u{301} · قائمة · 🎤";
        let translated = translate_content(Value::String(text.to_owned()), false)
            .ok()
            .unwrap();
        assert_eq!(translated, text);
        for padding in 0..4 {
            let prefix = "a".repeat(MAX_REPAIR_TEXT - padding);
            let input = format!("{prefix}🎤{text}");
            let clipped = truncate(&input);
            assert_eq!(clipped, prefix);
            assert!(clipped.len() <= MAX_REPAIR_TEXT);
            assert_eq!(std::str::from_utf8(clipped.as_bytes()).unwrap(), clipped);
        }
    }
}
