//! Gemini `generateContent` and `streamGenerateContent` client.
//!
//! The API key is sent only in the `x-goog-api-key` header. Request URLs never
//! carry it, including when the endpoint base already has a query string.
//! Error bodies contribute at most a bounded status token; the body itself is
//! not copied into the error.
//!
//! [`vyane_core::Protocol::Gemini`] selects this wire client. The operations
//! are inherent methods with the same shapes as `vyane_core::ChatClient`.

use std::collections::BTreeMap;

use futures::stream::BoxStream;
use reqwest::RequestBuilder;
use serde_json::{Map, Value, json};
use vyane_core::{
    AssistantContentPart, AssistantToolTurn, AuthMaterial, CancellationToken, ChatMessage,
    ChatOutcome, ChatRequest, Effort, Endpoint, ErrorKind, GenParams, ModelId, ModelToolCall,
    NativeExecutionAuthority, Result, Role, Secret, StreamEvent, ToolCallArguments, ToolChatLimits,
    ToolChatMessage, ToolChatOutcome, ToolChatRequest, ToolChoice, ToolDefinition, Usage,
    VyaneError,
};

use crate::http::{ClientOptions, HttpClient};
use crate::sse::{StreamProtocol, response_to_stream};

const GENERATE_ACTION: &str = ":generateContent";
const STREAM_ACTION: &str = ":streamGenerateContent";
const SSE_QUERY: &[(&str, &str)] = &[("alt", "sse")];
const RESERVED_BODY_FIELDS: &[&str] = &[
    "contents",
    "systemInstruction",
    "tools",
    "toolConfig",
    "generationConfig",
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum GeminiStreamSignal {
    Text(String),
    Thought(String),
    Usage(Usage),
    Finish(String),
}

#[derive(Debug, Clone)]
pub struct GeminiClient {
    http: HttpClient,
    api_key: Option<Secret>,
}

impl GeminiClient {
    pub fn new(endpoint: Endpoint) -> Result<Self> {
        Self::with_options(endpoint, ClientOptions::default())
    }

    pub fn with_options(endpoint: Endpoint, options: ClientOptions) -> Result<Self> {
        let api_key = checked_key(endpoint.auth.as_ref())?;
        let redacted = api_key.clone();
        let http = HttpClient::new(
            Endpoint {
                base_url: endpoint.base_url,
                auth: None,
            },
            options,
        )?
        .with_status_formatter(move |kind, status, body| {
            sanitized_status_error(kind, status, body, redacted.as_ref().map(Secret::expose))
        });
        Ok(Self { http, api_key })
    }

    pub async fn complete(&self, req: ChatRequest) -> Result<ChatOutcome> {
        let body = chat_body(&req)?;
        let value = self
            .post_model(&req.model, GENERATE_ACTION, &[], body)
            .await?;
        chat_outcome_from_value(value, self.secret())
    }

    pub async fn complete_turn(&self, req: ToolChatRequest) -> Result<ToolChatOutcome> {
        self.ensure_tool_request(&req)?;
        let body = tool_body(&req)?;
        let value = self
            .post_model(&req.model, GENERATE_ACTION, &[], body)
            .await?;
        tool_outcome_from_value(value, self.secret())
    }

    pub async fn complete_turn_authorized(
        &self,
        req: ToolChatRequest,
        turn: u32,
        authority: &dyn NativeExecutionAuthority,
        cancel: &CancellationToken,
    ) -> Result<ToolChatOutcome> {
        self.ensure_tool_request(&req)?;
        let body = tool_body(&req)?;
        let path = self.prepare(req.model.as_str(), GENERATE_ACTION, &[])?;
        let value: Value = self
            .http
            .post_json_authorized(
                path.as_str(),
                body,
                |request| self.decorate(request, "application/json"),
                turn,
                authority,
                cancel,
            )
            .await?;
        tool_outcome_from_value(value, self.secret())
    }

    pub async fn stream(
        &self,
        req: ChatRequest,
    ) -> Result<BoxStream<'static, Result<StreamEvent>>> {
        let body = chat_body(&req)?;
        let path = self.prepare(req.model.as_str(), STREAM_ACTION, SSE_QUERY)?;
        let response = self
            .http
            .post_stream_query(&path, SSE_QUERY, body, |request| {
                self.decorate(request, "text/event-stream")
            })
            .await?;
        Ok(response_to_stream(response, StreamProtocol::Gemini))
    }

    async fn post_model(
        &self,
        model: &ModelId,
        action: &str,
        query: &[(&str, &str)],
        body: Value,
    ) -> Result<Value> {
        let path = self.prepare(model.as_str(), action, query)?;
        self.http
            .post_json_query(&path, query, body, |request| {
                self.decorate(request, "application/json")
            })
            .await
    }

    fn prepare(&self, model: &str, action: &str, query: &[(&str, &str)]) -> Result<String> {
        let path = action_path(model, action)?;
        let url = self.http.url_with_query(&path, query)?;
        reject_leaky_url(&url, self.secret())?;
        Ok(path)
    }

    fn decorate(&self, request: RequestBuilder, accept: &'static str) -> RequestBuilder {
        let request = request.header("accept", accept);
        match &self.api_key {
            Some(key) => request.header("x-goog-api-key", key.expose()),
            None => request,
        }
    }

    fn secret(&self) -> Option<&str> {
        self.api_key.as_ref().map(Secret::expose)
    }

    fn ensure_tool_request(&self, req: &ToolChatRequest) -> Result<()> {
        req.validate().map_err(|error| {
            VyaneError::new(
                ErrorKind::Config,
                format!("invalid typed tool-chat request ({})", error.as_str()),
            )
        })
    }
}

fn checked_key(auth: Option<&AuthMaterial>) -> Result<Option<Secret>> {
    let Some(auth) = auth else {
        return Ok(None);
    };
    if reqwest::header::HeaderValue::from_str(auth.secret.expose()).is_err() {
        return Err(VyaneError::config(
            "Gemini API key is not a valid HTTP header value",
        ));
    }
    Ok(Some(auth.secret.clone()))
}

fn model_segment(model: &str) -> Result<&str> {
    let model = model.strip_prefix("models/").unwrap_or(model);
    let safe = !model.is_empty()
        && model != "."
        && model != ".."
        && !model.contains("..")
        && model.len() <= 256
        && model
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if safe {
        Ok(model)
    } else {
        Err(VyaneError::config(
            "Gemini model id must be a single safe path segment",
        ))
    }
}

fn action_path(model: &str, action: &str) -> Result<String> {
    let model = model_segment(model)?;
    Ok(format!("models/{model}{action}"))
}

fn reject_leaky_url(url: &url::Url, secret: Option<&str>) -> Result<()> {
    for (key, value) in url.query_pairs() {
        if is_credential_query_key(&key) {
            return Err(VyaneError::config(
                "Gemini request URL must not include credential query parameters",
            ));
        }
        if contains_secret(&value, secret) {
            return Err(VyaneError::config(
                "Gemini request URL must not contain the API key",
            ));
        }
    }
    if url
        .path()
        .split('/')
        .any(|segment| secret.is_some_and(|secret| !secret.is_empty() && segment.contains(secret)))
    {
        return Err(VyaneError::config(
            "Gemini request URL must not contain the API key",
        ));
    }
    Ok(())
}

fn is_credential_query_key(key: &str) -> bool {
    [
        "key",
        "api_key",
        "api-key",
        "apikey",
        "access_token",
        "token",
        "secret",
        "client_secret",
        "x-goog-api-key",
    ]
    .iter()
    .any(|candidate| key.eq_ignore_ascii_case(candidate))
}

pub(crate) fn sanitized_status_error(
    kind: ErrorKind,
    status: reqwest::StatusCode,
    body: &[u8],
    secret: Option<&str>,
) -> VyaneError {
    let message = match gemini_error_status(body, secret) {
        Some(token) => format!("HTTP status {} ({token})", status.as_u16()),
        None => format!("HTTP status {}", status.as_u16()),
    };
    VyaneError::new(kind, message)
}

fn gemini_error_status(body: &[u8], secret: Option<&str>) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?.trim();
    if text.is_empty() {
        return None;
    }
    let value: Value = serde_json::from_str(text).ok()?;
    let token = value.get("error")?.get("status")?.as_str()?;
    if !is_reason_token(token) || contains_secret(token, secret) {
        return None;
    }
    Some(token.to_string())
}

fn chat_body(req: &ChatRequest) -> Result<Value> {
    let system = system_instruction(
        req.messages
            .iter()
            .filter(|message| message.role == Role::System)
            .map(|message| message.content.as_str()),
    );
    let contents = contents_from_chat(&req.messages)?;
    assemble_body(system, contents, None, None, &req.params)
}

fn tool_body(req: &ToolChatRequest) -> Result<Value> {
    let system = system_instruction(req.messages.iter().filter_map(|message| match message {
        ToolChatMessage::Text(message) if message.role == Role::System => {
            Some(message.content.as_str())
        }
        _ => None,
    }));
    let contents = contents_from_tool(&req.messages)?;
    let tools = tools_value(&req.tools)?;
    let config = tool_config(&req.tool_choice, tools.is_some());
    assemble_body(system, contents, tools, config, &req.params)
}

fn system_instruction<'a>(texts: impl IntoIterator<Item = &'a str>) -> Option<Value> {
    let parts: Vec<Value> = texts
        .into_iter()
        .filter(|text| !text.is_empty())
        .map(|text| json!({ "text": text }))
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(json!({ "parts": parts }))
    }
}

struct OutboundTurn {
    role: &'static str,
    parts: Vec<Value>,
}

impl OutboundTurn {
    fn into_value(self) -> Value {
        json!({
            "role": self.role,
            "parts": self.parts,
        })
    }
}

fn push_turn(turns: &mut Vec<OutboundTurn>, role: &'static str, parts: Vec<Value>) {
    if parts.is_empty() {
        return;
    }
    if let Some(last) = turns.last_mut()
        && last.role == role
    {
        last.parts.extend(parts);
        return;
    }
    turns.push(OutboundTurn { role, parts });
}

fn finish_turns(turns: Vec<OutboundTurn>) -> Result<Vec<Value>> {
    let Some(first) = turns.first() else {
        return Err(VyaneError::config("Gemini request has no contents"));
    };
    if first.role != "user" {
        return Err(VyaneError::config(
            "Gemini contents must start with a user turn",
        ));
    }
    Ok(turns.into_iter().map(OutboundTurn::into_value).collect())
}

fn text_part(text: &str, thought: bool) -> Option<Value> {
    if text.is_empty() {
        return None;
    }
    if thought {
        Some(json!({ "text": text, "thought": true }))
    } else {
        Some(json!({ "text": text }))
    }
}

fn contents_from_chat(messages: &[ChatMessage]) -> Result<Vec<Value>> {
    let mut turns = Vec::new();
    for message in messages {
        let role = match message.role {
            Role::System => continue,
            Role::User => "user",
            Role::Assistant => "model",
        };
        let mut parts = Vec::new();
        if let Some(part) = text_part(&message.content, false) {
            parts.push(part);
        }
        push_turn(&mut turns, role, parts);
    }
    finish_turns(turns)
}

fn contents_from_tool(messages: &[ToolChatMessage]) -> Result<Vec<Value>> {
    let mut turns = Vec::new();
    let mut pending: BTreeMap<String, String> = BTreeMap::new();
    for message in messages {
        match message {
            ToolChatMessage::Text(message) => match message.role {
                Role::System => {}
                Role::User | Role::Assistant => {
                    if !pending.is_empty() {
                        return Err(VyaneError::config(
                            "Gemini contents cannot include a text turn while function calls are open",
                        ));
                    }
                    let role = if message.role == Role::User {
                        "user"
                    } else {
                        "model"
                    };
                    let mut parts = Vec::new();
                    if let Some(part) = text_part(&message.content, false) {
                        parts.push(part);
                    }
                    push_turn(&mut turns, role, parts);
                }
            },
            ToolChatMessage::Assistant(turn) => {
                if turn.has_refusal() {
                    return Err(VyaneError::config(
                        "Gemini typed turns cannot represent a refusal",
                    ));
                }
                if !pending.is_empty() {
                    return Err(VyaneError::config(
                        "Gemini contents cannot include a model turn while function calls are open",
                    ));
                }
                let mut parts = Vec::new();
                if let Some(reasoning) = turn.reasoning.as_deref()
                    && let Some(part) = text_part(reasoning, true)
                {
                    parts.push(part);
                }
                if turn.content_parts.is_empty() {
                    if let Some(part) = text_part(&turn.text, false) {
                        parts.push(part);
                    }
                } else {
                    for part in &turn.content_parts {
                        match part {
                            AssistantContentPart::Text { text } => {
                                if let Some(part) = text_part(text, false) {
                                    parts.push(part);
                                }
                            }
                            AssistantContentPart::Refusal { .. } => {
                                return Err(VyaneError::config(
                                    "Gemini typed turns cannot represent a refusal",
                                ));
                            }
                        }
                    }
                }
                for call in &turn.tool_calls {
                    parts.push(function_call_part(call)?);
                    if pending.insert(call.id.clone(), call.name.clone()).is_some() {
                        return Err(VyaneError::config("Gemini functionCall id is duplicated"));
                    }
                }
                push_turn(&mut turns, "model", parts);
            }
            ToolChatMessage::ToolResult(result) => {
                let Some(name) = pending.remove(&result.tool_call_id) else {
                    return Err(VyaneError::config(
                        "Gemini functionResponse does not match an open functionCall",
                    ));
                };
                push_turn(
                    &mut turns,
                    "user",
                    vec![function_response_part(
                        &name,
                        &result.tool_call_id,
                        &result.content,
                        result.is_error,
                    )],
                );
            }
        }
    }
    if !pending.is_empty() {
        return Err(VyaneError::config(
            "Gemini request still has function calls without function responses",
        ));
    }
    finish_turns(turns)
}

fn function_call_part(call: &ModelToolCall) -> Result<Value> {
    let args = match &call.arguments {
        ToolCallArguments::Object(arguments) => {
            let mut object = Map::new();
            for (key, value) in arguments {
                object.insert(key.clone(), value.clone());
            }
            Value::Object(object)
        }
        ToolCallArguments::InvalidJson { .. } => {
            return Err(VyaneError::config(
                "Gemini functionCall arguments must be a JSON object",
            ));
        }
    };
    let mut function_call = Map::new();
    function_call.insert("name".to_string(), json!(call.name));
    function_call.insert("args".to_string(), args);
    if !call.id.is_empty() {
        function_call.insert("id".to_string(), json!(call.id));
    }
    Ok(json!({ "functionCall": function_call }))
}

fn function_response_part(name: &str, id: &str, content: &str, is_error: bool) -> Value {
    let mut function_response = Map::new();
    function_response.insert("name".to_string(), json!(name));
    function_response.insert("response".to_string(), response_object(content, is_error));
    if !id.is_empty() {
        function_response.insert("id".to_string(), json!(id));
    }
    json!({ "functionResponse": function_response })
}

fn response_object(content: &str, is_error: bool) -> Value {
    if let Ok(Value::Object(object)) = serde_json::from_str(content) {
        return Value::Object(object);
    }
    if is_error {
        json!({ "error": content })
    } else {
        json!({ "result": content })
    }
}

fn tools_value(tools: &[ToolDefinition]) -> Result<Option<Value>> {
    if tools.is_empty() {
        return Ok(None);
    }
    let mut declarations = Vec::with_capacity(tools.len());
    for tool in tools {
        if !tool.input_schema.is_object() {
            return Err(VyaneError::config(
                "Gemini function parameters must be a JSON object",
            ));
        }
        declarations.push(json!({
            "name": tool.name,
            "description": tool.description,
            "parameters": tool.input_schema,
        }));
    }
    Ok(Some(json!([{ "functionDeclarations": declarations }])))
}

fn tool_config(choice: &ToolChoice, enabled: bool) -> Option<Value> {
    if !enabled {
        return None;
    }
    let mut calling = Map::new();
    match choice {
        ToolChoice::Auto => {
            calling.insert("mode".to_string(), json!("AUTO"));
        }
        ToolChoice::None => {
            calling.insert("mode".to_string(), json!("NONE"));
        }
        ToolChoice::Required => {
            calling.insert("mode".to_string(), json!("ANY"));
        }
        ToolChoice::Named(name) => {
            calling.insert("mode".to_string(), json!("ANY"));
            calling.insert("allowedFunctionNames".to_string(), json!([name]));
        }
    }
    Some(json!({ "functionCallingConfig": calling }))
}

fn assemble_body(
    system: Option<Value>,
    contents: Vec<Value>,
    tools: Option<Value>,
    tool_config: Option<Value>,
    params: &GenParams,
) -> Result<Value> {
    let mut body = Map::new();
    body.insert("contents".to_string(), Value::Array(contents));
    if let Some(system) = system {
        body.insert("systemInstruction".to_string(), system);
    }
    if let Some(tools) = tools {
        body.insert("tools".to_string(), tools);
    }
    if let Some(tool_config) = tool_config {
        body.insert("toolConfig".to_string(), tool_config);
    }
    if let Some(generation) = generation_config(params)? {
        body.insert("generationConfig".to_string(), generation);
    }
    for (key, value) in &params.extra {
        if RESERVED_BODY_FIELDS.contains(&key.as_str()) {
            continue;
        }
        body.entry(key.clone()).or_insert_with(|| value.clone());
    }
    Ok(Value::Object(body))
}

fn generation_config(params: &GenParams) -> Result<Option<Value>> {
    let mut config = Map::new();
    if let Some(temperature) = params.temperature {
        config.insert("temperature".to_string(), finite_f32(temperature)?);
    }
    if let Some(top_p) = params.top_p {
        config.insert("topP".to_string(), finite_f32(top_p)?);
    }
    if let Some(max_output_tokens) = params.max_output_tokens {
        config.insert("maxOutputTokens".to_string(), json!(max_output_tokens));
    }
    if let Some(effort) = params.effort {
        config.insert(
            "thinkingConfig".to_string(),
            json!({
                "includeThoughts": true,
                "thinkingBudget": effort_budget(effort),
            }),
        );
    }
    if let Some(Value::Object(extra)) = params.extra.get("generationConfig") {
        for (key, value) in extra {
            config.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    if config.is_empty() {
        Ok(None)
    } else {
        Ok(Some(Value::Object(config)))
    }
}

fn finite_f32(value: f32) -> Result<Value> {
    if !value.is_finite() {
        return Err(VyaneError::config(
            "Gemini generation parameter must be finite",
        ));
    }
    Ok(json!(value))
}

fn effort_budget(effort: Effort) -> u32 {
    match effort {
        Effort::Low => 1024,
        Effort::Medium => 4096,
        Effort::High => 8192,
        Effort::Xhigh => 16_384,
    }
}

#[derive(Debug, Default)]
struct Interpreted {
    text: String,
    content_parts: Vec<AssistantContentPart>,
    reasoning: String,
    tool_calls: Vec<ModelToolCall>,
    events: Vec<GeminiStreamSignal>,
    usage: Option<Usage>,
    model_echo: Option<String>,
    finish_reason: Option<String>,
}

pub(crate) fn stream_signals(data: &str) -> Result<Vec<GeminiStreamSignal>> {
    let value: Value =
        serde_json::from_str(data).map_err(|_| protocol("malformed Gemini SSE JSON"))?;
    let parsed = interpret(&value, None, false)?;
    let mut signals = parsed.events;
    if let Some(usage) = parsed.usage {
        signals.push(GeminiStreamSignal::Usage(usage));
    }
    if let Some(reason) = parsed.finish_reason {
        signals.push(GeminiStreamSignal::Finish(reason));
    }
    Ok(signals)
}

fn chat_outcome_from_value(value: Value, secret: Option<&str>) -> Result<ChatOutcome> {
    let parsed = interpret(&value, secret, false)?;
    Ok(ChatOutcome {
        text: parsed.text,
        usage: parsed.usage,
        model_echo: parsed.model_echo,
        finish_reason: parsed.finish_reason,
    })
}

fn tool_outcome_from_value(value: Value, secret: Option<&str>) -> Result<ToolChatOutcome> {
    let parsed = interpret(&value, secret, true)?;
    let mut content_parts = parsed.content_parts;
    if content_parts.len() == 1
        && matches!(
            content_parts.first(),
            Some(AssistantContentPart::Text { .. })
        )
        && parsed.tool_calls.is_empty()
    {
        content_parts.clear();
    }
    let outcome = ToolChatOutcome {
        assistant: AssistantToolTurn {
            text: parsed.text,
            content_parts,
            reasoning: if parsed.reasoning.is_empty() {
                None
            } else {
                Some(parsed.reasoning)
            },
            refusal: None,
            tool_calls: parsed.tool_calls,
        },
        usage: parsed.usage,
        model_echo: parsed.model_echo,
        finish_reason: parsed.finish_reason,
    };
    outcome.validate().map_err(|error| {
        protocol(format!(
            "invalid Gemini tool-chat response ({})",
            error.as_str()
        ))
    })?;
    Ok(outcome)
}

fn interpret(
    value: &Value,
    secret: Option<&str>,
    allow_function_calls: bool,
) -> Result<Interpreted> {
    if !value.is_object() {
        return Err(protocol("malformed Gemini response JSON"));
    }
    let candidates = candidate_slice(value)?;
    if candidates.len() > 1 {
        return Err(protocol("Gemini response contained multiple candidates"));
    }
    if candidates.is_empty()
        && let Some(reason) = explicit_block_reason(value)?
    {
        return Err(blocked_error(reason));
    }
    let mut parsed = Interpreted::default();
    if let Some(candidate) = candidates.first() {
        parsed.finish_reason = candidate_finish_reason(candidate, secret)?;
        if let Some(parts) = parts_of(candidate)? {
            absorb_parts(&mut parsed, parts, allow_function_calls)?;
        }
    }
    if let Some(usage) = value.get("usageMetadata").filter(|usage| !usage.is_null()) {
        parsed.usage = Some(usage_from_metadata(usage)?);
    }
    parsed.model_echo = model_echo(value, secret)?;
    Ok(parsed)
}

fn candidate_slice(value: &Value) -> Result<&[Value]> {
    match value.get("candidates") {
        None | Some(Value::Null) => Ok(&[]),
        Some(Value::Array(candidates)) => Ok(candidates.as_slice()),
        Some(_) => Err(protocol("malformed Gemini candidates")),
    }
}

fn explicit_block_reason(value: &Value) -> Result<Option<&str>> {
    let Some(feedback) = value
        .get("promptFeedback")
        .filter(|feedback| !feedback.is_null())
    else {
        return Ok(None);
    };
    let Some(feedback) = feedback.as_object() else {
        return Err(protocol("malformed Gemini prompt feedback"));
    };
    optional_string(
        feedback.get("blockReason"),
        "Gemini block reason was rejected",
    )
}

fn blocked_error(reason: &str) -> VyaneError {
    if is_reason_token(reason) {
        protocol(format!("Gemini prompt was blocked ({reason})"))
    } else {
        protocol("Gemini prompt was blocked")
    }
}

fn parts_of(candidate: &Value) -> Result<Option<&[Value]>> {
    let Some(content) = candidate
        .get("content")
        .filter(|content| !content.is_null())
    else {
        return Ok(None);
    };
    let Some(content) = content.as_object() else {
        return Err(protocol("Gemini response content was not an object"));
    };
    match content.get("role") {
        None | Some(Value::Null) => {}
        Some(Value::String(role)) if role == "model" => {}
        Some(Value::String(_)) => {
            return Err(protocol("Gemini response had a non-model content role"));
        }
        Some(_) => {
            return Err(protocol("Gemini response content role was not a string"));
        }
    }
    match content.get("parts") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(parts)) => Ok(Some(parts.as_slice())),
        Some(_) => Err(protocol("Gemini response parts were not an array")),
    }
}

fn absorb_parts(
    parsed: &mut Interpreted,
    parts: &[Value],
    allow_function_calls: bool,
) -> Result<()> {
    if parts.len() > ToolChatLimits::CONTENT_PARTS {
        return Err(protocol("Gemini response exceeded the part limit"));
    }
    for part in parts {
        let Some(object) = part.as_object() else {
            return Err(protocol("Gemini response part was not an object"));
        };
        if object.contains_key("functionResponse") {
            return Err(protocol(
                "Gemini response contained a functionResponse part",
            ));
        }
        for key in object.keys() {
            if !matches!(
                key.as_str(),
                "text" | "thought" | "thoughtSignature" | "functionCall"
            ) {
                return Err(protocol("Gemini response contained an unsupported part"));
            }
        }
        let thought = match object.get("thought") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(thought)) => *thought,
            Some(_) => return Err(protocol("Gemini thought flag was not a boolean")),
        };
        match optional_string(object.get("text"), "Gemini text part was not a string")? {
            Some(text) if !text.is_empty() && thought => {
                parsed.reasoning.push_str(text);
                parsed
                    .events
                    .push(GeminiStreamSignal::Thought(text.to_string()));
            }
            Some(text) if !text.is_empty() => {
                parsed.text.push_str(text);
                parsed.content_parts.push(AssistantContentPart::Text {
                    text: text.to_string(),
                });
                parsed
                    .events
                    .push(GeminiStreamSignal::Text(text.to_string()));
            }
            Some(_) | None => {}
        }
        if let Some(call) = object.get("functionCall").filter(|call| !call.is_null()) {
            if !allow_function_calls {
                return Err(protocol("Gemini text response contained a functionCall"));
            }
            let index = parsed.tool_calls.len();
            parsed.tool_calls.push(tool_call_from_value(call, index)?);
        }
    }
    Ok(())
}

fn tool_call_from_value(value: &Value, index: usize) -> Result<ModelToolCall> {
    let Some(object) = value.as_object() else {
        return Err(protocol("Gemini functionCall was not an object"));
    };
    let name = optional_string(
        object.get("name"),
        "Gemini functionCall name was not a string",
    )?
    .filter(|name| !name.is_empty())
    .ok_or_else(|| protocol("Gemini functionCall is missing a name"))?;
    let id = match optional_string(object.get("id"), "Gemini functionCall id was not a string")? {
        Some(id) if !id.is_empty() => id.to_string(),
        _ => format!("gemini-call-{}", index + 1),
    };
    let arguments = match object.get("args") {
        None | Some(Value::Null) => ToolCallArguments::Object(BTreeMap::new()),
        Some(Value::Object(arguments)) => ToolCallArguments::Object(
            arguments
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        ),
        Some(other) => {
            let raw = serde_json::to_string(other)
                .map_err(|_| protocol("Gemini functionCall arguments could not be read"))?;
            if raw.len() > ToolChatLimits::ARGUMENT_BYTES {
                return Err(protocol(
                    "Gemini functionCall arguments exceeded structural limits",
                ));
            }
            ToolCallArguments::InvalidJson { raw }
        }
    };
    Ok(ModelToolCall {
        id,
        name: name.to_string(),
        arguments,
    })
}

fn usage_from_metadata(value: &Value) -> Result<Usage> {
    let Some(object) = value.as_object() else {
        return Err(protocol("malformed Gemini usage metadata"));
    };
    Ok(Usage {
        input_tokens: count_or_zero(object.get("promptTokenCount"))?,
        output_tokens: count_or_zero(object.get("candidatesTokenCount"))?,
        reasoning_tokens: optional_count(object.get("thoughtsTokenCount"))?,
        cached_input_tokens: optional_count(object.get("cachedContentTokenCount"))?,
    })
}

fn count_or_zero(value: Option<&Value>) -> Result<u64> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => number
            .as_u64()
            .ok_or_else(|| protocol("malformed Gemini usage metadata")),
        Some(_) => Err(protocol("malformed Gemini usage metadata")),
    }
}

fn optional_count(value: Option<&Value>) -> Result<Option<u64>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| protocol("malformed Gemini usage metadata")),
        Some(_) => Err(protocol("malformed Gemini usage metadata")),
    }
}

fn candidate_finish_reason(candidate: &Value, secret: Option<&str>) -> Result<Option<String>> {
    let raw = optional_string(
        candidate.get("finishReason"),
        "Gemini finish reason was rejected",
    )?;
    bounded_reason(raw, secret)
}

fn bounded_reason(value: Option<&str>, secret: Option<&str>) -> Result<Option<String>> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if !is_reason_token(value) || contains_secret(value, secret) {
        return Err(protocol("Gemini finish reason was rejected"));
    }
    Ok(Some(value.to_string()))
}

fn model_echo(value: &Value, secret: Option<&str>) -> Result<Option<String>> {
    let raw = match value.get("modelVersion").or_else(|| value.get("model")) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(model)) => model.as_str(),
        Some(_) => return Err(protocol("Gemini model version was rejected")),
    };
    if raw.is_empty() {
        return Ok(None);
    }
    if raw.len() > ToolChatLimits::MODEL_BYTES
        || raw.chars().any(char::is_control)
        || contains_secret(raw, secret)
    {
        return Err(protocol("Gemini model version was rejected"));
    }
    Ok(Some(raw.to_string()))
}

fn optional_string<'a>(value: Option<&'a Value>, invalid: &'static str) -> Result<Option<&'a str>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.as_str())),
        Some(_) => Err(protocol(invalid)),
    }
}

fn is_reason_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn contains_secret(value: &str, secret: Option<&str>) -> bool {
    secret.is_some_and(|secret| !secret.is_empty() && value.contains(secret))
}

fn protocol(message: impl Into<String>) -> VyaneError {
    VyaneError::new(ErrorKind::Protocol, message)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;

    use reqwest::StatusCode;
    use serde_json::json;
    use vyane_core::{
        AssistantToolTurn, AuthMaterial, AuthStyle, ChatMessage, Effort, Endpoint, ErrorKind,
        GenParams, ModelId, ModelToolCall, Secret, ToolCallArguments, ToolChatLimits,
        ToolChatMessage, ToolChatRequest, ToolChoice, ToolDefinition, ToolResultMessage, Usage,
    };

    use super::*;

    const CANARY: &str = "gem-canary-key-0123456789";

    fn params() -> GenParams {
        let mut extra = Map::new();
        extra.insert(
            "generationConfig".to_string(),
            json!({
                "temperature": 0.1,
                "stopSequences": ["END"]
            }),
        );
        extra.insert("safetySettings".to_string(), json!([]));
        GenParams {
            temperature: Some(0.5),
            top_p: Some(0.25),
            max_output_tokens: Some(32),
            effort: Some(Effort::Low),
            extra,
        }
    }

    fn tool() -> ToolDefinition {
        ToolDefinition {
            name: "read_file".into(),
            description: "Read one file".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "path": { "type": "string" } }
            }),
        }
    }

    fn call() -> ModelToolCall {
        ModelToolCall {
            id: "call_1".into(),
            name: "read_file".into(),
            arguments: ToolCallArguments::Object(BTreeMap::from([(
                "path".into(),
                Value::String("README.md".into()),
            )])),
        }
    }

    #[test]
    fn debug_and_header_validation_do_not_echo_the_key() {
        let client = GeminiClient::new(Endpoint {
            base_url: "https://example.test/v1beta".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new(CANARY),
            }),
        })
        .unwrap();
        let rendered = format!("{client:?}");
        assert!(rendered.contains("Secret(***)"));
        assert!(!rendered.contains(CANARY));

        let error = GeminiClient::new(Endpoint {
            base_url: "https://example.test/v1beta".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::XApiKey,
                secret: Secret::new("bad\r\nkey"),
            }),
        })
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Config);
        assert!(!error.message.contains("bad"));
        assert!(!error.message.contains('\n'));
    }

    #[test]
    fn model_segment_accepts_one_safe_id() {
        assert_eq!(
            model_segment("models/gemini-2.5-flash").unwrap(),
            "gemini-2.5-flash"
        );
        for model in [
            "",
            ".",
            "..",
            "../x",
            "a/b",
            "a?key=secret",
            "a#frag",
            "a:b",
            "a b",
            "models/../x",
        ] {
            let error = model_segment(model).unwrap_err();
            assert_eq!(error.kind, ErrorKind::Config, "{model}");
            assert!(!error.message.contains("secret"));
        }
    }

    #[test]
    fn urls_reject_credential_query_and_key_in_path() {
        let query = url::Url::parse("https://example.test/v1beta?key=secret-value").unwrap();
        let error = reject_leaky_url(&query, Some("other-key")).unwrap_err();
        assert_eq!(error.kind, ErrorKind::Config);
        assert!(!error.message.contains("secret-value"));

        let path = url::Url::parse(&format!(
            "https://example.test/models/{CANARY}:generateContent"
        ))
        .unwrap();
        let error = reject_leaky_url(&path, Some(CANARY)).unwrap_err();
        assert!(!error.message.contains(CANARY));
        assert!(!format!("{error}").contains(CANARY));
    }

    #[test]
    fn status_errors_keep_a_token_and_drop_the_body() {
        let body = format!(
            r#"{{"error":{{"code":429,"message":"{CANARY} plus a long complaint","status":"RESOURCE_EXHAUSTED"}}}}"#
        );
        let error = sanitized_status_error(
            ErrorKind::RateLimited,
            StatusCode::TOO_MANY_REQUESTS,
            body.as_bytes(),
            Some(CANARY),
        );
        assert_eq!(error.message, "HTTP status 429 (RESOURCE_EXHAUSTED)");
        assert!(!error.message.contains(CANARY));

        let garbage = format!("not-json {CANARY} {}", "x".repeat(100_000));
        let error = sanitized_status_error(
            ErrorKind::Protocol,
            StatusCode::INTERNAL_SERVER_ERROR,
            garbage.as_bytes(),
            Some(CANARY),
        );
        assert_eq!(error.message, "HTTP status 500");
        assert!(error.message.len() < 64);
        assert!(!error.to_string().contains(CANARY));
    }

    #[test]
    fn chat_body_maps_system_merged_turns_and_generation() {
        let body = chat_body(&ChatRequest {
            model: ModelId::new("gemini-2.5-flash"),
            messages: vec![
                ChatMessage::system("rule a"),
                ChatMessage::system(""),
                ChatMessage::system("rule b"),
                ChatMessage::user("one"),
                ChatMessage::user("two"),
                ChatMessage::assistant("prior"),
                ChatMessage::user("again"),
            ],
            params: params(),
        })
        .unwrap();

        assert_eq!(
            body["systemInstruction"]["parts"],
            json!([{ "text": "rule a" }, { "text": "rule b" }])
        );
        assert_eq!(body["contents"][0]["role"], "user");
        assert_eq!(
            body["contents"][0]["parts"],
            json!([{ "text": "one" }, { "text": "two" }])
        );
        assert_eq!(body["contents"][1]["role"], "model");
        assert_eq!(body["contents"][1]["parts"][0]["text"], "prior");
        assert_eq!(body["contents"][2]["parts"][0]["text"], "again");
        assert_eq!(body["generationConfig"]["temperature"], json!(0.5_f32));
        assert_eq!(body["generationConfig"]["topP"], json!(0.25_f32));
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 32);
        assert_eq!(body["generationConfig"]["stopSequences"], json!(["END"]));
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({ "includeThoughts": true, "thinkingBudget": 1024 })
        );
        assert_eq!(body["safetySettings"], json!([]));
        assert!(body.get("tools").is_none());
    }

    #[test]
    fn tool_body_round_trips_function_call_and_response() {
        let request = ToolChatRequest {
            model: ModelId::new("gemini-2.5-flash"),
            messages: vec![
                ToolChatMessage::system("be careful"),
                ToolChatMessage::user("read the notes"),
                ToolChatMessage::Assistant(AssistantToolTurn {
                    text: "I'll read it".into(),
                    content_parts: Vec::new(),
                    reasoning: Some("Need the file".into()),
                    refusal: None,
                    tool_calls: vec![call()],
                }),
                ToolChatMessage::ToolResult(ToolResultMessage {
                    tool_call_id: "call_1".into(),
                    content: r#"{"ok":true}"#.into(),
                    is_error: false,
                }),
            ],
            tools: vec![tool()],
            tool_choice: ToolChoice::Named("read_file".into()),
            params: GenParams::default(),
        };
        request.validate().unwrap();
        let body = tool_body(&request).unwrap();

        assert_eq!(body["systemInstruction"]["parts"][0]["text"], "be careful");
        assert_eq!(body["contents"][0]["role"], "user");
        let model = &body["contents"][1];
        assert_eq!(model["role"], "model");
        assert_eq!(model["parts"][0]["thought"], true);
        assert_eq!(model["parts"][0]["text"], "Need the file");
        assert_eq!(model["parts"][1]["text"], "I'll read it");
        assert_eq!(model["parts"][2]["functionCall"]["name"], "read_file");
        assert_eq!(model["parts"][2]["functionCall"]["id"], "call_1");
        assert_eq!(
            model["parts"][2]["functionCall"]["args"]["path"],
            "README.md"
        );
        let response = &body["contents"][2]["parts"][0]["functionResponse"];
        assert_eq!(response["name"], "read_file");
        assert_eq!(response["id"], "call_1");
        assert_eq!(response["response"]["ok"], true);
        assert_eq!(body["toolConfig"]["functionCallingConfig"]["mode"], "ANY");
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
            json!(["read_file"])
        );
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["name"],
            "read_file"
        );

        let error_part = function_response_part("read_file", "call_1", "boom", true);
        assert_eq!(error_part["functionResponse"]["response"]["error"], "boom");
    }

    #[test]
    fn response_separates_thoughts_usage_and_tool_calls() {
        let value = json!({
            "modelVersion": "gemini-2.5-flash",
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [
                        {"text": "hidden", "thought": true},
                        {"text": "answer"},
                        {
                            "functionCall": {
                                "name": "read_file",
                                "args": {"path": "README.md"}
                            }
                        }
                    ]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 9,
                "candidatesTokenCount": 4,
                "thoughtsTokenCount": 2,
                "cachedContentTokenCount": 1
            }
        });
        let text = chat_outcome_from_value(value.clone(), Some(CANARY)).unwrap_err();
        assert_eq!(
            text.message,
            "Gemini text response contained a functionCall"
        );
        assert!(!text.message.contains(CANARY));

        let outcome = tool_outcome_from_value(value, Some(CANARY)).unwrap();
        assert_eq!(outcome.assistant.text, "answer");
        assert_eq!(outcome.assistant.reasoning.as_deref(), Some("hidden"));
        assert_eq!(outcome.assistant.tool_calls.len(), 1);
        assert_eq!(outcome.assistant.tool_calls[0].id, "gemini-call-1");
        assert_eq!(outcome.assistant.tool_calls[0].name, "read_file");
        assert_eq!(outcome.model_echo.as_deref(), Some("gemini-2.5-flash"));
        assert_eq!(outcome.finish_reason.as_deref(), Some("STOP"));
        assert_eq!(
            outcome.usage,
            Some(Usage {
                input_tokens: 9,
                output_tokens: 4,
                reasoning_tokens: Some(2),
                cached_input_tokens: Some(1),
            })
        );
        assert_eq!(outcome.assistant.content_parts.len(), 1);
    }

    #[test]
    fn unsafe_parts_blocks_and_usage_do_not_echo_payloads() {
        let inline = json!({
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [{
                        "inlineData": { "mimeType": "image/png", "data": CANARY }
                    }]
                }
            }]
        });
        let error = chat_outcome_from_value(inline, Some(CANARY)).unwrap_err();
        assert_eq!(
            error.message,
            "Gemini response contained an unsupported part"
        );
        assert!(!error.to_string().contains(CANARY));

        let blocked = json!({
            "promptFeedback": { "blockReason": format!("SAFETY {CANARY}") }
        });
        let error = chat_outcome_from_value(blocked, Some(CANARY)).unwrap_err();
        assert_eq!(error.message, "Gemini prompt was blocked");
        assert!(!error.message.contains(CANARY));

        let safe_block = json!({ "promptFeedback": { "blockReason": "SAFETY" } });
        let error = chat_outcome_from_value(safe_block, None).unwrap_err();
        assert_eq!(error.message, "Gemini prompt was blocked (SAFETY)");

        let usage = json!({
            "candidates": [{ "content": { "parts": [{ "text": "ok" }] }, "finishReason": "STOP" }],
            "usageMetadata": { "promptTokenCount": "many" }
        });
        let error = chat_outcome_from_value(usage, None).unwrap_err();
        assert_eq!(error.message, "malformed Gemini usage metadata");

        let mut parts = Vec::new();
        for _ in 0..=ToolChatLimits::CONTENT_PARTS {
            parts.push(json!({ "text": "x" }));
        }
        let limited = json!({
            "candidates": [{ "content": { "parts": parts } }]
        });
        let error = chat_outcome_from_value(limited, None).unwrap_err();
        assert_eq!(error.message, "Gemini response exceeded the part limit");
    }

    #[test]
    fn refusal_and_invalid_arguments_fail_before_a_lossy_body() {
        let refusal = ToolChatRequest {
            model: ModelId::new("gemini-2.5-flash"),
            messages: vec![
                ToolChatMessage::user("hello"),
                ToolChatMessage::Assistant(AssistantToolTurn {
                    text: String::new(),
                    content_parts: Vec::new(),
                    reasoning: None,
                    refusal: Some("no".into()),
                    tool_calls: Vec::new(),
                }),
            ],
            tools: Vec::new(),
            tool_choice: ToolChoice::Auto,
            params: GenParams::default(),
        };
        let error = tool_body(&refusal).unwrap_err();
        assert_eq!(
            error.message,
            "Gemini typed turns cannot represent a refusal"
        );

        let invalid = ToolChatRequest {
            model: ModelId::new("gemini-2.5-flash"),
            messages: vec![
                ToolChatMessage::user("hello"),
                ToolChatMessage::Assistant(AssistantToolTurn {
                    text: String::new(),
                    content_parts: Vec::new(),
                    reasoning: None,
                    refusal: None,
                    tool_calls: vec![ModelToolCall {
                        id: "call_1".into(),
                        name: "read_file".into(),
                        arguments: ToolCallArguments::InvalidJson {
                            raw: format!("{{not-json {CANARY}}}"),
                        },
                    }],
                }),
                ToolChatMessage::ToolResult(ToolResultMessage {
                    tool_call_id: "call_1".into(),
                    content: "ok".into(),
                    is_error: false,
                }),
            ],
            tools: vec![tool()],
            tool_choice: ToolChoice::None,
            params: GenParams::default(),
        };
        let error = tool_body(&invalid).unwrap_err();
        assert_eq!(
            error.message,
            "Gemini functionCall arguments must be a JSON object"
        );
        assert!(!error.message.contains(CANARY));
    }
}
