// src/router/service.rs

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    extract::{rejection::JsonRejection, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::legacy_tiers::LegacyTierNumbers;
use crate::pipeline::cascade::{CascadeGraph, Slot};
use crate::pipeline::tier::FALLBACK_TIER_NAME;
#[cfg(test)]
use crate::pipeline::tier::TierId;
use crate::pipeline::runner::{CascadeRunner, Resolution, RunOutcome, TierTrace};
use crate::pipeline::tagger::JointTagStore;
use crate::pipeline::task::{
    Decision, Reading, Task, TierPolicyMap, TierReading, LABEL_JEV, LABEL_LLM,
};
use crate::tagging::{is_sampled, TagInput, TagQueue};
use crate::telemetry::{
    DispatchAttemptRecord, FinalResultRecord, FinalRouting, Hashes, RouteRecord, Sampling,
    Tier1Outcome as Tier1Record, TaskDecisionRecord, TaskLabelScore, TierOutcomeRecord,
    Tier2Outcome as Tier2Record, Tier3Outcome as Tier3Record, Tier4Outcome as Tier4Record,
};

use super::{
    cascade::Strategy,
    dispatch::{DispatchAttempt, DownstreamDispatcher, FinalResult},
};

pub struct AppDependencies {
    pub cascade: Arc<CascadeRunner>,
    /// All configured task contracts, used by the generic task execution API.
    pub task_profiles: Vec<Task>,
    pub route_profile: Task,
    pub tier_policies: Arc<TierPolicyMap>,
    pub dispatcher: DownstreamDispatcher,
    pub hashes: Hashes,
    pub capture_tx: mpsc::Sender<RouteRecord>,
    pub tag_queue: TagQueue,
    pub tag_profile: Option<Task>,
    pub joint_tags: JointTagStore,
    pub tag_in_request: bool,
    pub tag_sample_prob: f32,
    pub joint_tag_ttl: Duration,
    pub budget: Duration,
    /// Numbers for the numbered telemetry fields. Consulted only when a record
    /// is built; nothing upstream of telemetry sees them.
    pub legacy: Arc<LegacyTierNumbers>,
}

#[derive(Clone)]
pub struct AppState {
    cascade: Arc<CascadeRunner>,
    route_profile: Task,
    tier_policies: Arc<TierPolicyMap>,
    dispatcher: Arc<DownstreamDispatcher>,
    hashes: Arc<Hashes>,
    capture_tx: mpsc::Sender<RouteRecord>,
    tag_queue: TagQueue,
    tag_profile: Option<Task>,
    joint_tags: JointTagStore,
    tag_in_request: bool,
    tag_sample_prob: f32,
    joint_tag_ttl: Duration,
    budget: Duration,
    cascade_order: Arc<CascadeGraph>,
    legacy: Arc<LegacyTierNumbers>,
}

#[derive(Clone, Copy, Debug)]
struct RequestContext {
    request_id: Uuid,
}

#[derive(Deserialize)]
pub struct CompletionRequest {
    #[serde(default, deserialize_with = "deserialize_request_id")]
    request_id: Option<Uuid>,
    prompt: Option<String>,
    messages: Option<Vec<ChatMessage>>,
    model: Option<String>,
    stream: Option<bool>,
    state: Option<Value>,
    questions: Option<Map<String, Value>>,
    /// OpenAI-compatible generation options (tools, tool_choice, temperature, etc.).
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Debug, Deserialize)]
struct ChatMessage {
    role: String,
    #[serde(default)]
    content: Value,
    /// Preserve additional OpenAI message fields such as tool_calls and tool_call_id.
    #[serde(flatten)]
    extra: Map<String, Value>,
}

impl ChatMessage {
    fn prompt_content(&self) -> String {
        match &self.content {
            Value::String(content) => content.clone(),
            Value::Null => String::new(),
            content => content.to_string(),
        }
    }

    fn to_value(&self) -> Value {
        let mut message = self.extra.clone();
        message.insert("role".into(), Value::String(self.role.clone()));
        message.insert("content".into(), self.content.clone());
        Value::Object(message)
    }
}

pub fn app(dependencies: AppDependencies) -> Router {
    let task_api = super::task_api::router(
        Arc::clone(&dependencies.cascade),
        dependencies.task_profiles,
        Arc::clone(&dependencies.tier_policies),
        dependencies.budget,
    );
    let state = AppState {
        cascade_order: dependencies.cascade.graph(),
        legacy: dependencies.legacy,
        cascade: dependencies.cascade,
        route_profile: dependencies.route_profile,
        tier_policies: dependencies.tier_policies,
        dispatcher: Arc::new(dependencies.dispatcher),
        hashes: Arc::new(dependencies.hashes),
        capture_tx: dependencies.capture_tx,
        tag_queue: dependencies.tag_queue,
        tag_profile: dependencies.tag_profile,
        joint_tags: dependencies.joint_tags,
        tag_in_request: dependencies.tag_in_request,
        tag_sample_prob: dependencies.tag_sample_prob,
        joint_tag_ttl: dependencies.joint_tag_ttl,
        budget: dependencies.budget,
    };

    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/v1/completions", post(completion))
        .route("/v1/chat/completions", post(completion))
        .route("/v1/decisions", post(completion))
        .with_state(state)
        .nest("/v1/tasks", task_api)
}

async fn completion(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Result<Json<CompletionRequest>, JsonRejection>,
) -> Response {
    let request = match request {
        Ok(Json(request)) => request,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "invalid_request",
                    "detail": "request body must be valid JSON and request_id, when present, must be a UUID"
                })),
            )
                .into_response();
        }
    };

    let request_context = match resolve_request_context(&headers, request.request_id) {
        Ok(context) => context,
        Err(detail) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "invalid_request", "detail": detail})),
            )
                .into_response();
        }
    };

    let response = complete(state, request, &request_context).await;
    attach_request_id(response, &request_context)
}

fn deserialize_request_id<'de, D>(deserializer: D) -> Result<Option<Uuid>, D::Error>
where
    D: Deserializer<'de>,
{
    Uuid::deserialize(deserializer).map(Some)
}

fn resolve_request_context(
    headers: &HeaderMap,
    body_request_id: Option<Uuid>,
) -> Result<RequestContext, &'static str> {
    let mut values = headers.get_all("x-request-id").iter();
    let header_value = values.next();
    if values.next().is_some() {
        return Err("X-Request-ID must be supplied at most once");
    }

    let header_request_id = match header_value {
        Some(value) => {
            let raw = value
                .to_str()
                .map_err(|_| "X-Request-ID must contain a valid UUID")?;
            Some(Uuid::parse_str(raw)
                .map_err(|_| "X-Request-ID must contain a valid UUID")?)
        }
        None => None,
    };

    let request_id = match (header_request_id, body_request_id) {
        (Some(header), Some(body)) if header != body => {
            return Err("X-Request-ID conflicts with JSON request_id");
        }
        (Some(header), _) => header,
        (None, Some(body)) => body,
        (None, None) => Uuid::new_v4(),
    };

    Ok(RequestContext { request_id })
}

fn attach_request_id(mut response: Response, context: &RequestContext) -> Response {
    let value = HeaderValue::from_str(&context.request_id.to_string())
        .expect("canonical UUID text is a valid HTTP header value");
    response.headers_mut().insert("x-request-id", value);
    response
}

async fn complete(
    state: AppState,
    request: CompletionRequest,
    request_context: &RequestContext,
) -> Response {
    if request.stream == Some(true) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "streaming_not_supported", "detail": "send stream=false or omit stream"})),
        )
            .into_response();
    }
    if request.messages.as_ref().is_some_and(Vec::is_empty) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_request", "detail": "messages must not be empty"})),
        )
            .into_response();
    }
    if request.messages.is_some()
        && (request.prompt.is_some() || request.state.is_some() || request.questions.is_some())
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_request", "detail": "provide messages or prompt/state/questions, not both"})),
        )
            .into_response();
    }
    if request.state.is_some() != request.questions.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "invalid_request",
                "detail": "state and questions must be provided together"
            })),
        )
            .into_response();
    }

    let route_input = match (&request.prompt, &request.state, &request.questions) {
        (Some(prompt), _, _) => Some(prompt.clone()),
        (None, Some(state), Some(questions)) => {
            Some(format!("{state}\n{}", Value::Object(questions.clone())))
        }
        (None, None, None) => request.messages.as_ref().map(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message.role == "user")
                .map(ChatMessage::prompt_content)
                .unwrap_or_else(|| messages_to_prompt(messages))
        }),
        _ => None,
    };
    let Some(route_input) = route_input else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "invalid_request",
                "detail": "provide prompt, or both state and questions"
            })),
        )
            .into_response();
    };

    let fallback_prompt = match (&request.state, &request.questions) {
        (Some(state), Some(questions)) => format!(
            "Answer the user's typed decision request. Use the supplied state and questions and \
             return one JSON object keyed by question id. For choice questions, return the chosen \
             label; for score questions, return the score; for noul questions, return the noul \
             probability.\nState:\n{}\nQuestions:\n{}",
            state,
            Value::Object(questions.clone())
        ),
        _ => request
            .messages
            .as_ref()
            .map(|messages| messages_to_prompt(messages))
            .unwrap_or_else(|| route_input.clone()),
    };

    tracing::info!(
        chat_completion = request.messages.is_some(),
        prompt_len = route_input.len(),
        "completion request accepted"
    );

    // Mint the correlation ID before any inference. The identical ID controls
    // deterministic sampling and joins route/task records in ClickHouse.
    let request_id = request_context.request_id.to_string();
    let route_started = Instant::now();
    let include_joint_tag = state.tag_in_request
        && state.tag_profile.is_some()
        && is_sampled(&request_id, state.tag_sample_prob);
    let request_profiles = if include_joint_tag {
        vec![
            state.route_profile.clone(),
            state.tag_profile.clone().expect("checked above"),
        ]
    } else {
        vec![state.route_profile.clone()]
    };

    let outcome = if include_joint_tag {
        let split = Arc::clone(&state.cascade).run_split(
            route_input.clone(),
            request_profiles.clone(),
            BTreeSet::from([String::from("route")]),
            Arc::clone(&state.tier_policies),
            state.budget,
        );
        state.joint_tags.register(request_id.clone(), split.done, state.joint_tag_ttl);
        split.required.await.unwrap_or_else(|error| {
            warn!(request_id = %request_id, error = %error, "required cascade result channel closed");
            RunOutcome { tasks: Default::default(), tier_calls: Vec::new() }
        })
    } else {
        state.cascade.run(
            &route_input,
            &request_profiles,
            &state.tier_policies,
            state.budget,
        ).await
    };
    for call in &outcome.tier_calls {
        tracing::debug!(
            tier = %call.tier,
            task_count = call.tasks.len(),
            elapsed_ms = call.took.as_secs_f64() * 1000.0,
            "cascade tier completed"
        );
    }
    let (strategy, mut record) =
        route_record(request_id, &route_input, &state.hashes, &state.cascade_order, &state.legacy, &request_profiles, &outcome, route_started);

    tracing::info!(
        request_id = %record.request_id,
        strategy = strategy.as_str(),
        decided_by_tier = record.cascade_decision_tier,
        "dispatching completion request to terminal strategy"
    );

    let generative_messages = request.messages.as_ref().map(|messages| {
        Value::Array(messages.iter().map(ChatMessage::to_value).collect())
    });
    let generative_options = request.messages.as_ref().map(|_| &request.extra);

    match state
        .dispatcher
        .execute_with_messages(
            &record.request_id,
            strategy,
            &fallback_prompt,
            request.state.as_ref(),
            request.questions.as_ref(),
            generative_messages.as_ref(),
            generative_options,
        )
        .await
    {
        Ok(result) => {
            let payload = if request.messages.is_some() {
                openai_chat_response(&result.payload, request.model.as_deref())
            } else {
                result.payload.clone()
            };
            let response_text = payload.to_string();
            let request_id = record.request_id.clone();
            apply_dispatch_result(&mut record, &result.attempts, &result.final_result, result.request_latency);
            capture(&state.capture_tx, record);
            state.tag_queue.enqueue(TagInput {
                request_id,
                prompt: route_input.clone(),
                response: Some(response_text),
            });
            (StatusCode::OK, Json(payload)).into_response()
        }
        Err(error) => {
            let detail = error.error.to_string();
            let request_id = record.request_id.clone();
            apply_dispatch_result(&mut record, &error.attempts, &error.final_result, error.request_latency);
            capture(&state.capture_tx, record);
            state.tag_queue.enqueue(TagInput {
                request_id,
                prompt: route_input.clone(),
                response: Some(format!(
                    "{{\"error\":\"generative_provider_unavailable\",\"detail\":{detail:?}}}"
                )),
            });
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": "generative_provider_unavailable",
                    "detail": detail
                })),
            )
                .into_response()
        }
    }
}

fn route_record(
    request_id: String,
    prompt: &str,
    hashes: &Hashes,
    tiers: &CascadeGraph,
    legacy: &LegacyTierNumbers,
    profiles: &[Task],
    outcome: &RunOutcome,
    started: Instant,
) -> (Strategy, RouteRecord) {
    let route_outcome = outcome.tasks.get(&String::from("route"));
    // The numeric value is the legacy ordinal (0 for a tier without one); the
    // name is the identity. Fallback keeps its historical value of 6.
    let (strategy, decision_tier, decision_tier_name, decision_tier_id) = match route_outcome.map(|task| &task.resolution) {
        Some(Resolution::Tier { tier_id, tier, reading, .. }) => (
            strategy_for_label(&reading.label),
            legacy.ordinal_of(tier).unwrap_or(0),
            tier.to_string(),
            tier_id.to_string(),
        ),
        Some(Resolution::Fallback { label }) => {
            (strategy_for_label(label), 6, FALLBACK_TIER_NAME.to_string(), String::new())
        }
        Some(Resolution::Deferred) | None => (Strategy::Generative, 6, FALLBACK_TIER_NAME.to_string(), String::new()),
    };

    let trace = route_outcome.map(|task| task.trace.as_slice()).unwrap_or(&[]);
    for entry in trace {
        tracing::debug!(
            tier = %entry.tier,
            model_id = %entry.model_id,
            decision = ?entry.decision,
            "route task tier trace"
        );
    }
    let tier1_outcome = trace_for_ordinal(trace, legacy, 1)
        .map(tier1_record)
        .unwrap_or(Tier1Record {
            confidence: 0.0,
            decided: false,
            reason: "disabled".into(),
        });
    let tier2_outcome = trace_for_ordinal(trace, legacy, 2).map(tier2_record);
    let tier3_outcome = trace_for_ordinal(trace, legacy, 3).map(tier3_record);
    let tier4_outcome = trace_for_ordinal(trace, legacy, 4).map(tier3_record);
    let latency_us = started.elapsed().as_micros();
    let task_decisions = outcome.tasks.iter().map(|(task_id, task_outcome)| {
        let output_kind = profiles.iter()
            .find(|profile| profile.name.as_str() == task_id.as_str())
            .map(|profile| profile.output_kind.as_str())
            .unwrap_or("unknown");
        let latency_ms = outcome.tier_calls.iter()
            .filter(|call| call.tasks.iter().any(|task| task.as_str() == task_id.as_str()))
            .map(|call| call.took.as_secs_f64() * 1000.0)
            .sum();
        match &task_outcome.resolution {
            Resolution::Tier { tier_id, tier, model_id, reading } => TaskDecisionRecord {
                task_id: task_id.as_str().to_string(),
                output_kind: output_kind.to_string(),
                status: "resolved".into(),
                latency_ms,
                resolving_tier: legacy.ordinal_of(tier),
                resolving_tier_name: Some(tier.to_string()),
                resolving_tier_id: Some(tier_id.to_string()),
                model_id: Some(model_id.clone()),
                label: Some(reading.label.clone()),
                confidence: Some(reading.confidence),
                scores: reading.scores.iter().map(|(label, score)| TaskLabelScore {
                    label: label.clone(),
                    score: *score,
                }).collect(),
            },
            Resolution::Fallback { label } => TaskDecisionRecord {
                task_id: task_id.as_str().to_string(),
                output_kind: output_kind.to_string(),
                status: "fallback".into(),
                latency_ms,
                resolving_tier: None,
                resolving_tier_name: None,
                resolving_tier_id: None,
                model_id: None,
                label: Some(label.clone()),
                confidence: None,
                scores: Vec::new(),
            },
            Resolution::Deferred => TaskDecisionRecord {
                task_id: task_id.as_str().to_string(),
                output_kind: output_kind.to_string(),
                status: "deferred".into(),
                latency_ms,
                resolving_tier: None,
                resolving_tier_name: None,
                resolving_tier_id: None,
                model_id: None,
                label: None,
                confidence: None,
                scores: Vec::new(),
            },
        }
    }).collect();

    let record = RouteRecord {
        request_id,
        timestamp: Utc::now(),
        prompt_raw: prompt.to_string(),
        hashes: hashes.clone(),
        tasks: task_decisions,
        tier_outcomes: tier_outcome_records(trace, tiers),
        tier1_outcome,
        tier2_outcome,
        tier3_outcome,
        tier4_outcome: tier4_outcome.map(|record| Tier4Record {
            score: record.score,
            reason: record.reason,
        }),
        cascade_decision_tier: decision_tier,
        decided_by_tier_name: decision_tier_name.clone(),
        decided_by_tier_id: decision_tier_id,
        dispatch_attempts: Vec::new(),
        final_result: None,
        final_routing: FinalRouting {
            backend: String::new(),
            tier: decision_tier,
            tier_name: decision_tier_name,
            latency_us,
        },
        router_classification_latency_us: latency_us,
        downstream_invocation_latency_ms: 0.0,
        request_latency_primary_ms: None,
        request_latency_failover_ms: None,
        downstream_outcome: None,
        downstream_tier: None,
        is_failover: false,
        failure_reason: None,
        sampling: Sampling::default(),
    };

    (strategy, record)
}

fn strategy_for_label(label: &str) -> Strategy {
    if label == LABEL_JEV {
        Strategy::Decision
    } else {
        Strategy::Generative
    }
}

/// Copy the dispatch result into canonical telemetry and legacy projections.
/// Dispatch attempts and final_result are authoritative. The old flat fields
/// remain only for consumers that have not yet moved to the new columns.
fn apply_dispatch_result(
    record: &mut RouteRecord,
    attempts: &[DispatchAttempt],
    final_result: &FinalResult,
    request_latency: Duration,
) {
    record.dispatch_attempts = attempts.iter().map(|attempt| DispatchAttemptRecord {
        strategy: attempt.strategy.as_str().to_string(),
        provider: attempt.provider.map(|provider| provider.as_str().to_string()),
        model_id: attempt.model_id.clone(),
        outcome: attempt.outcome.clone(),
        latency_ms: attempt.latency.as_secs_f64() * 1000.0,
        failure_reason: attempt.failure_reason.clone(),
    }).collect();
    record.final_result = Some(FinalResultRecord {
        strategy: final_result.strategy.as_str().to_string(),
        provider: final_result.provider.map(|provider| provider.as_str().to_string()),
        model_id: final_result.model_id.clone(),
        status: final_result.status.to_string(),
        failure_reason: final_result.failure_reason.clone(),
    });

    record.final_routing.backend = final_result.provider
        .map(|provider| provider.as_str()).unwrap_or("").to_string();
    // Keep cascade_decision_tier as a cascade ordinal only. In particular,
    // the historic value 6 means fallback; it never means Generative.
    record.final_routing.tier = record.cascade_decision_tier;
    record.final_routing.tier_name = record.decided_by_tier_name.clone();
    record.final_routing.latency_us += request_latency.as_micros();
    record.downstream_invocation_latency_ms = attempts.iter()
        .map(|attempt| attempt.latency.as_secs_f64() * 1000.0)
        .sum();
    record.downstream_outcome = Some(final_result.status.to_string());
    record.downstream_tier = Some(final_result.strategy.as_str().to_string());
    record.is_failover = attempts.len() > 1;
    record.failure_reason = attempts.iter()
        .find_map(|attempt| attempt.failure_reason.clone());
    if record.is_failover {
        record.request_latency_failover_ms = Some(request_latency.as_secs_f64() * 1000.0);
    } else {
        record.request_latency_primary_ms = Some(request_latency.as_secs_f64() * 1000.0);
    }
}

/// Every tier that ran for the route task, by name, in execution order. This is
/// the complete per-tier record; it covers tiers that have no legacy number and
/// so never appear in the numbered fields below.
fn tier_outcome_records(trace: &[TierTrace], tiers: &CascadeGraph) -> Vec<TierOutcomeRecord> {
    trace
        .iter()
        .map(|entry| {
            let (status, label, confidence, scores) = match &entry.reading {
                TierReading::Scored(reading) => (
                    "scored",
                    Some(reading.label.clone()),
                    Some(reading.confidence),
                    reading
                        .scores
                        .iter()
                        .map(|(label, score)| TaskLabelScore { label: label.clone(), score: *score })
                        .collect(),
                ),
                TierReading::Abstain(_) => ("abstain", None, None, Vec::new()),
                TierReading::Unsupported => ("unsupported", None, None, Vec::new()),
            };
            TierOutcomeRecord {
                tier: entry.tier.to_string(),
                tier_id: entry.tier_id.to_string(),
                position: tiers.slot(&entry.tier_id).map(Slot::index).unwrap_or_default(),
                model_id: entry.model_id.clone(),
                status: status.into(),
                decided: matches!(&entry.decision, Decision::Resolve(_)),
                reason: decision_reason(entry),
                label,
                confidence,
                scores,
            }
        })
        .collect()
}

/// The numbered telemetry fields (`tier1_outcome` .. `tier4_outcome`) describe
/// the original four tiers. Find the trace entry of whichever registered tier
/// carries that legacy number.
fn trace_for_ordinal<'a>(
    trace: &'a [TierTrace],
    legacy: &LegacyTierNumbers,
    ordinal: u8,
) -> Option<&'a TierTrace> {
    let id = legacy.name_of(ordinal)?;
    trace.iter().find(|entry| &entry.tier == id)
}

fn decision_reason(trace: &TierTrace) -> String {
    match &trace.decision {
        Decision::Resolve(_) => "resolved".into(),
        Decision::Pass { reason, .. } => (*reason).into(),
    }
}

fn decision_score(trace: &TierTrace) -> f32 {
    match &trace.decision {
        Decision::Resolve(reading) => reading.confidence,
        Decision::Pass { score, .. } => *score,
    }
}

fn tier1_record(trace: &TierTrace) -> Tier1Record {
    let confidence = match &trace.reading {
        TierReading::Scored(reading) => reading
            .scores
            .iter()
            .find(|(label, _)| label == LABEL_JEV)
            .map(|(_, score)| *score)
            .unwrap_or(reading.confidence),
        TierReading::Abstain(_) | TierReading::Unsupported => 0.0,
    };
    Tier1Record {
        confidence,
        decided: matches!(&trace.decision, Decision::Resolve(_)),
        reason: decision_reason(trace),
    }
}

fn tier2_record(trace: &TierTrace) -> Tier2Record {
    let (p_jev, p_llm, raw_probabilities) = match &trace.reading {
        TierReading::Scored(Reading { scores, .. }) => {
            let p_jev = scores
                .iter()
                .find(|(label, _)| label == LABEL_JEV)
                .map(|(_, score)| *score)
                .unwrap_or(0.0);
            let p_llm = scores
                .iter()
                .find(|(label, _)| label == LABEL_LLM)
                .map(|(_, score)| *score)
                .unwrap_or(0.0);
            (p_jev, p_llm, scores.iter().map(|(_, score)| *score).collect())
        }
        TierReading::Abstain(_) | TierReading::Unsupported => (0.0, 0.0, Vec::new()),
    };
    Tier2Record {
        p_jev,
        p_llm,
        raw_probabilities,
        reason: decision_reason(trace),
    }
}

fn tier3_record(trace: &TierTrace) -> Tier3Record {
    Tier3Record {
        score: decision_score(trace),
        reason: decision_reason(trace),
    }
}

fn capture(sender: &mpsc::Sender<RouteRecord>, record: RouteRecord) {
    match sender.try_send(record) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(record)) => {
            warn!(request_id = %record.request_id, "routing capture queue is full; dropping record");
        }
        Err(mpsc::error::TrySendError::Closed(record)) => {
            warn!(request_id = %record.request_id, "routing capture writer is unavailable; dropping record");
        }
    }
}

fn messages_to_prompt(messages: &[ChatMessage]) -> String {
    messages
        .iter()
        .map(|message| format!("{}: {}", message.role, message.prompt_content()))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn openai_chat_response(payload: &Value, requested_model: Option<&str>) -> Value {
    if payload.get("choices").is_some() {
        return payload.clone();
    }
    let content = payload
        .get("response")
        .and_then(Value::as_str)
        .or_else(|| payload.pointer("/message/content").and_then(Value::as_str))
        .unwrap_or_default();
    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .or(requested_model)
        .unwrap_or("unknown");
    json!({
        "id": format!("chatcmpl-{}", Uuid::new_v4()),
        "object": "chat.completion",
        "created": Utc::now().timestamp(),
        "model": model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": "stop"
        }]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_response_wraps_an_ollama_style_payload() {
        let payload = json!({"response": "hello", "model": "test-model"});
        let response = openai_chat_response(&payload, None);
        assert_eq!(response["choices"][0]["message"]["content"], "hello");
        assert_eq!(response["model"], "test-model");
    }

    #[test]
    fn existing_chat_completion_payload_is_preserved() {
        let payload = json!({"choices": [{"message": {"content": "hello"}}]});
        assert_eq!(openai_chat_response(&payload, None), payload);
    }

    #[test]
    fn chat_request_preserves_tool_messages_and_generation_options() {
        let request: CompletionRequest = serde_json::from_value(json!({
            "messages": [
                {"role": "assistant", "content": null, "tool_calls": [{
                    "id": "call_lookup",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"}
                }]},
                {"role": "tool", "tool_call_id": "call_lookup", "content": "lookup result"}
            ],
            "tools": [{
                "type": "function",
                "function": {"name": "lookup", "parameters": {"type": "object"}}
            }],
            "tool_choice": "auto",
            "temperature": 0.25
        })).unwrap();

        let messages = request.messages.as_ref().unwrap();
        assert_eq!(
            messages[0].to_value()["tool_calls"][0]["id"],
            "call_lookup"
        );
        assert_eq!(messages[1].to_value()["tool_call_id"], "call_lookup");
        assert_eq!(request.extra["tool_choice"], "auto");
        assert_eq!(request.extra["temperature"], 0.25);
        assert!(request.extra["tools"].is_array());
    }

    // ---- task-owned cascade and graph telemetry ---------------------------

    use crate::pipeline::cascade::Cascade;
    use crate::pipeline::tier::tname;
    use crate::pipeline::registry::TierRegistry;
    use crate::pipeline::runner::TaskOutcome;
    use crate::pipeline::task::{FallbackPolicy, OutputKind};
    use crate::pipeline::tier::{FakeEvaluate, ModelFormat, Params, RequestShape, Strategy, Tier, TierContext, TierOutput, Transport};
    use async_trait::async_trait;

    struct NamedTier;
    #[async_trait]
    impl FakeEvaluate for NamedTier {
        async fn evaluate(&self, ctx: &TierContext<'_>) -> TierOutput {
            TierOutput::abstain_all("named", ctx.tasks, "test")
        }
    }

    fn fixture() -> (Task, CascadeGraph) {
        let mut registry = TierRegistry::new();
        for name in ["rules", "prefilter", "modernbert"] {
            let (tier, params) = if name == "rules" {
                (
                    Tier { strategy: Strategy::Rules, transport: Transport::InProcess, request_shape: None },
                    Params { model_format: None, model: None, config: Some("test-rules".into()),
                        endpoint: None, timeout_ms: None, enabled: None },
                )
            } else {
                (
                    Tier { strategy: Strategy::Encoder, transport: Transport::Grpc, request_shape: Some(RequestShape::Score) },
                    Params { model_format: Some(ModelFormat::Onnx), model: Some(name.into()), config: None,
                        endpoint: Some("http://127.0.0.1:9".into()), timeout_ms: Some(250), enabled: None },
                )
            };
            registry.register_fake(tname(name), tier, params, Arc::new(NamedTier)).unwrap();
        }
        let task = Task {
            name: "route".into(),
            cascade: Cascade::from_names(
                &[tname("rules"), tname("prefilter"), tname("modernbert")],
            ).unwrap(),
            output_kind: OutputKind::Binary,
            labels: Some(vec![LABEL_JEV.into(), LABEL_LLM.into()]),
            label_metadata: Vec::new(),
            taxonomy_version: None,
            fallback: FallbackPolicy::Label(LABEL_LLM.into()),
        };
        let graph = CascadeGraph::from_tasks(&[task.clone()], &registry).unwrap();
        (task, graph)
    }

    /// rules is 1 and modernbert is 3; prefilter has no legacy number.
    fn legacy() -> LegacyTierNumbers {
        LegacyTierNumbers::new([(tname("rules"), 1), (tname("modernbert"), 3)]).unwrap()
    }

    fn test_tier_id(name: &str) -> TierId {
        fixture().1.id_for_name(&tname(name)).expect("test tier exists")
    }

    fn trace(tier: &str, reading: TierReading, decision: Decision) -> TierTrace {
        TierTrace {
            tier_id: test_tier_id(tier),
            tier: tname(tier),
            model_id: format!("m-{tier}"),
            reading,
            decision,
        }
    }

    fn pass() -> Decision {
        Decision::Pass { reason: "below_threshold", top_guess: None, score: 0.4 }
    }

    fn record_for(resolution: Resolution, trace: Vec<TierTrace>) -> RouteRecord {
        let (profile, graph) = fixture();
        let outcome = RunOutcome {
            tasks: [("route".to_string(), TaskOutcome { resolution, trace })].into(),
            tier_calls: Vec::new(),
        };
        let hashes = Hashes { tier1_toml: "t1".into(), tier2_bin: "t2".into() };
        route_record(
            "11111111-1111-4111-8111-111111111111".into(),
            "prompt",
            &hashes,
            &graph,
            &legacy(),
            &[profile],
            &outcome,
            Instant::now(),
        ).1
    }

    #[test]
    fn route_record_carries_legacy_number_and_tier_name() {
        let reading = Reading::new(LABEL_JEV, 0.97);
        let record = record_for(
            Resolution::Tier { tier_id: test_tier_id("modernbert"), tier: tname("modernbert"), model_id: "m".into(), reading: reading.clone() },
            vec![
                trace("rules", TierReading::Abstain("conflict"), pass()),
                trace("modernbert", TierReading::Scored(reading.clone()), Decision::Resolve(reading)),
            ],
        );
        assert_eq!(record.decided_by_tier_name, "modernbert");
        assert_eq!(record.cascade_decision_tier, 3);
        assert_eq!(record.final_routing.tier, 3);
        assert_eq!(record.tasks[0].resolving_tier, Some(3));
        assert_eq!(record.tasks[0].resolving_tier_name.as_deref(), Some("modernbert"));
        // Numbered outcomes are filled by legacy ordinal, not by position.
        assert!(!record.tier1_outcome.decided);
        assert_eq!(record.tier1_outcome.reason, "below_threshold");
        assert!(record.tier3_outcome.is_some());
        assert!(record.tier2_outcome.is_none());
    }

    #[test]
    fn a_tier_without_a_legacy_number_is_identified_by_name_only() {
        let reading = Reading::new(LABEL_JEV, 0.9);
        let record = record_for(
            Resolution::Tier { tier_id: test_tier_id("prefilter"), tier: tname("prefilter"), model_id: "m".into(), reading: reading.clone() },
            vec![trace("prefilter", TierReading::Scored(reading.clone()), Decision::Resolve(reading))],
        );
        assert_eq!(record.decided_by_tier_name, "prefilter");
        assert_eq!(record.cascade_decision_tier, 0);
        assert_eq!(record.tasks[0].resolving_tier, None);
        assert_eq!(record.tasks[0].resolving_tier_name.as_deref(), Some("prefilter"));
        // No numbered field claims the prefilter trace.
        assert!(record.tier3_outcome.is_none());
        assert_eq!(record.tier1_outcome.reason, "disabled");
    }

    #[test]
    fn fallback_is_named_and_keeps_its_historical_number() {
        let record = record_for(Resolution::Fallback { label: LABEL_LLM.into() }, Vec::new());
        assert_eq!(record.decided_by_tier_name, "fallback");
        assert_eq!(record.cascade_decision_tier, 6);
        assert_eq!(record.tasks[0].resolving_tier_name, None);
    }

    #[test]
    fn route_record_json_exposes_tier_names() {
        let record = record_for(Resolution::Fallback { label: LABEL_LLM.into() }, Vec::new());
        let json = serde_json::to_value(&record).unwrap();
        assert_eq!(json["decided_by_tier_name"], "fallback");
        assert_eq!(json["cascade_decision_tier"], 6);
        // Lines written before this field existed still deserialize.
        let mut legacy = json.clone();
        legacy.as_object_mut().unwrap().remove("decided_by_tier_name");
        let parsed: RouteRecord = serde_json::from_value(legacy).unwrap();
        assert_eq!(parsed.decided_by_tier_name, "");
    }

    // ---- name-keyed per-tier outcomes --------------------------------------

    #[test]
    fn tier_outcomes_list_every_tier_by_name_in_execution_order() {
        let reading = Reading { label: LABEL_JEV.into(), confidence: 0.97, scores: vec![(LABEL_JEV.into(), 0.97), (LABEL_LLM.into(), 0.03)] };
        let record = record_for(
            Resolution::Tier { tier_id: test_tier_id("modernbert"), tier: tname("modernbert"), model_id: "m".into(), reading: reading.clone() },
            vec![
                trace("rules", TierReading::Abstain("conflict"), pass()),
                trace("prefilter", TierReading::Unsupported, pass()),
                trace("modernbert", TierReading::Scored(reading.clone()), Decision::Resolve(reading)),
            ],
        );
        let names: Vec<_> = record.tier_outcomes.iter().map(|o| o.tier.as_str()).collect();
        assert_eq!(names, ["rules", "prefilter", "modernbert"]);

        let rules = &record.tier_outcomes[0];
        assert_eq!((rules.position, rules.status.as_str(), rules.decided), (0, "abstain", false));
        assert_eq!(rules.label, None);

        // A tier with no legacy ordinal is fully described here even though no
        // numbered field can hold it.
        let prefilter = &record.tier_outcomes[1];
        assert_eq!((prefilter.position, prefilter.status.as_str()), (1, "unsupported"));

        let winner = &record.tier_outcomes[2];
        assert_eq!((winner.position, winner.decided), (2, true));
        assert_eq!(winner.reason, "resolved");
        assert_eq!(winner.label.as_deref(), Some(LABEL_JEV));
        assert_eq!(winner.confidence, Some(0.97));
        assert_eq!(winner.scores.len(), 2);
        assert_eq!(winner.model_id, "m-modernbert");
    }

    #[test]
    fn a_tier_without_a_legacy_number_decides_visibly_in_tier_outcomes() {
        let reading = Reading::new(LABEL_JEV, 0.9);
        let record = record_for(
            Resolution::Tier { tier_id: test_tier_id("prefilter"), tier: tname("prefilter"), model_id: "m".into(), reading: reading.clone() },
            vec![trace("prefilter", TierReading::Scored(reading.clone()), Decision::Resolve(reading))],
        );
        assert!(record.tier3_outcome.is_none());
        assert_eq!(record.tier_outcomes.len(), 1);
        assert!(record.tier_outcomes[0].decided);
        assert_eq!(record.tier_outcomes[0].tier, "prefilter");
    }

    #[test]
    fn final_routing_carries_a_tier_name_matching_its_number() {
        let reading = Reading::new(LABEL_JEV, 0.97);
        let decided = record_for(
            Resolution::Tier { tier_id: test_tier_id("modernbert"), tier: tname("modernbert"), model_id: "m".into(), reading: reading.clone() },
            vec![trace("modernbert", TierReading::Scored(reading.clone()), Decision::Resolve(reading))],
        );
        assert_eq!((decided.final_routing.tier, decided.final_routing.tier_name.as_str()), (3, "modernbert"));

        let fallback = record_for(Resolution::Fallback { label: LABEL_LLM.into() }, Vec::new());
        assert_eq!((fallback.final_routing.tier, fallback.final_routing.tier_name.as_str()), (6, "fallback"));
        assert!(fallback.tier_outcomes.is_empty());
    }

    #[test]
    fn terminal_strategy_names_are_distinct_from_provider_names() {
        assert_eq!(Strategy::Decision.as_str(), "decision");
        assert_eq!(Strategy::Generative.as_str(), "generative");
    }

    #[test]
    fn records_written_before_tier_outcomes_still_deserialize() {
        let record = record_for(Resolution::Fallback { label: LABEL_LLM.into() }, Vec::new());
        let mut json = serde_json::to_value(&record).unwrap();
        json.as_object_mut().unwrap().remove("tier_outcomes");
        json["final_routing"].as_object_mut().unwrap().remove("tier_name");
        let parsed: RouteRecord = serde_json::from_value(json).unwrap();
        assert!(parsed.tier_outcomes.is_empty());
        assert_eq!(parsed.final_routing.tier_name, "");
    }

    #[test]
    fn request_id_resolution_obeys_header_and_json_contract() {
        let id = Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000").unwrap();
        let same_upper = id.to_string().to_uppercase();
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", HeaderValue::from_str(&id.to_string()).unwrap());
        assert_eq!(resolve_request_context(&headers, None).unwrap().request_id, id);
        headers.clear();
        assert_eq!(resolve_request_context(&headers, Some(id)).unwrap().request_id, id);
        let body_request = serde_json::from_value::<CompletionRequest>(json!({
            "request_id": id.to_string(),
            "prompt": "body compatibility"
        })).unwrap();
        assert_eq!(body_request.request_id, Some(id));

        headers.insert("x-request-id", HeaderValue::from_str(&same_upper).unwrap());
        assert_eq!(resolve_request_context(&headers, Some(id)).unwrap().request_id, id);

        let other = Uuid::parse_str("123e4567-e89b-42d3-a456-426614174001").unwrap();
        assert_eq!(resolve_request_context(&headers, Some(other)).unwrap_err(),
            "X-Request-ID conflicts with JSON request_id");
    }

    #[test]
    fn request_id_resolution_rejects_malformed_and_duplicate_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", HeaderValue::from_static("not-a-uuid"));
        assert_eq!(resolve_request_context(&headers, None).unwrap_err(),
            "X-Request-ID must contain a valid UUID");
        headers.clear();
        headers.append("x-request-id", HeaderValue::from_static("123e4567-e89b-42d3-a456-426614174000"));
        headers.append("x-request-id", HeaderValue::from_static("123e4567-e89b-42d3-a456-426614174001"));
        assert_eq!(resolve_request_context(&headers, None).unwrap_err(),
            "X-Request-ID must be supplied at most once");
    }

    #[test]
    fn absent_request_id_generates_a_unique_v4_uuid() {
        let first = resolve_request_context(&HeaderMap::new(), None).unwrap().request_id;
        let second = resolve_request_context(&HeaderMap::new(), None).unwrap().request_id;
        assert_ne!(first, second);
        assert_eq!(first.get_version_num(), 4);
        assert_eq!(second.get_version_num(), 4);
    }

    #[test]
    fn response_contains_the_resolved_request_id() {
        let id = Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000").unwrap();
        let context = RequestContext { request_id: id };
        let response = attach_request_id(
            (StatusCode::OK, Json(json!({"ok": true}))).into_response(),
            &context,
        );
        assert_eq!(response.headers().get("x-request-id").unwrap().to_str().unwrap(), id.to_string());
    }

    #[test]
    fn explicit_null_json_request_id_is_rejected() {
        let parsed = serde_json::from_value::<CompletionRequest>(json!({
            "request_id": null,
            "prompt": "body compatibility"
        }));
        assert!(parsed.is_err());
    }

    #[tokio::test]
    async fn concurrent_request_contexts_keep_distinct_ids() {
        let first_id = Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000").unwrap();
        let second_id = Uuid::parse_str("123e4567-e89b-42d3-a456-426614174001").unwrap();
        let mut first_headers = HeaderMap::new();
        first_headers.insert("x-request-id", HeaderValue::from_str(&first_id.to_string()).unwrap());
        let mut second_headers = HeaderMap::new();
        second_headers.insert("x-request-id", HeaderValue::from_str(&second_id.to_string()).unwrap());

        let (first, second) = tokio::join!(
            async { resolve_request_context(&first_headers, None).unwrap() },
            async { resolve_request_context(&second_headers, None).unwrap() },
        );
        assert_eq!(first.request_id, first_id);
        assert_eq!(second.request_id, second_id);
        assert_ne!(first.request_id, second.request_id);
    }

}
