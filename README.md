# OvenRouter

![OvenRouter](/assets/oven_router_logo.png)

<p align="center">
<i>"Not all prompts need to be baked at the same temperature."</i>
</p>

## Summary

OvenRouter is a configurable, multi-task inference and routing engine written in Rust. Its central extension point is the **task head**: an independently configured inference task with its own output contract, ordered cascade, resolution policies, and fallback behavior.

Organizations can add task heads to a shared inference substrate instead of building a separate pipeline for every classification problem. OvenRouter compiles the configured task paths into a shared execution graph, reuses materialized tier instances, and advances each task along its own path. Compatible model-backed heads can be evaluated together through one encoder representation, avoiding redundant encoding work.

A single deployment can therefore support distinct tasks such as tool-requirement classification, help-desk categorization, urgency assessment, and other domain-specific inference. Each task remains independently configurable; shared infrastructure does not force tasks to share labels, thresholds, or execution paths.

```text
                    Shared tier registry
                            |
                      CascadeGraph
                  _________|_________
                 /         |         \
          tool_requirement  tag (help-desk)  other task heads
             head             head          (as configured)
                 \_________  |  _________/
                           shared tiers
                                |
                      compatible encoder pass
```

Each head keeps its own output contract and resolution policy. The graph shares reusable tier instances; it does not turn the tasks into one combined classifier.

The first major application is **organizational tool routing**. A binary `tool_requirement` head determines whether a request requires an external tool. Requests that do not require tools proceed directly to generative inference. Requests that do enter Jev's tool-selection path, after which a generative model constructs the tool call and the MCP client executes it.

> **Implementation status:** the multi-task cascade and generic task-execution API are part of the current runtime. The new binary `tool_requirement` completion path, Jev tool-selection workflow, and MCP tool executor are the target architecture; they are **not yet implemented by the current runtime**. The current completion path still uses the legacy `jev_capable` / `needs_llm` route task and typed-decision / generative dispatch. This README distinguishes implemented behavior from the intended tool-routing design.

**Define the tasks. Share the cascade. Route the work.**

## Table of Contents

- [Design goals](#design-goals)
- [Task heads and the multi-task cascade](#task-heads-and-the-multi-task-cascade)
  * [What a task head defines](#what-a-task-head-defines)
  * [Shared tier registry and execution graph](#shared-tier-registry-and-execution-graph)
  * [Shared encoder execution](#shared-encoder-execution)
  * [Adding a task head](#adding-a-task-head)
- [Tool routing](#tool-routing)
  * [Tool-requirement classification](#tool-requirement-classification)
  * [Tool selection and execution](#tool-selection-and-execution)
  * [MCP compatibility](#mcp-compatibility)
  * [Current completion behavior](#current-completion-behavior)
- [Current configuration](#current-configuration)
- [Tier strategies](#tier-strategies)
  * [Cascade tiers](#cascade-tiers)
  * [Terminal strategies](#terminal-strategies)
  * [Strategy and provider ontology](#strategy-and-provider-ontology)
  * [Latency budget and target coverage](#latency-budget-and-target-coverage)
- [Repository layout](#repository-layout)
- [HTTP API](#http-api)
  * [Prompt completion](#prompt-completion)
  * [Chat completion](#chat-completion)
  * [Typed decision request](#typed-decision-request)
  * [Generic task execution](#generic-task-execution)
  * [Request correlation](#request-correlation)
- [Build and run](#build-and-run)
  * [Prerequisites](#prerequisites)
  * [Model artifacts](#model-artifacts)
  * [Principal runtime settings](#principal-runtime-settings)
- [Testing and validation](#testing-and-validation)
- [Observability](#observability)
- [Failure modes and fallback behavior](#failure-modes-and-fallback-behavior)
- [Known limitations and transition work](#known-limitations-and-transition-work)
- [Extending the router](#extending-the-router)
- [Contributing](#contributing)
- [License](#license)

---

## Design goals


- **Bounded latency.** Every cascade tier has an explicit p99 budget. The 5 ms target applies to requests resolved by the early cascade stages; terminal Decision and Generative latency is reported separately.
- **Early exit.** A task leaves the cascade at the first tier whose reading meets that task's policy for that tier.
- **Lean hot path.** Native Rust with an in-process FastText binding and no garbage collector.
- **Deterministic behavior.** Given the same input, model artifacts, and configuration, the router returns the same decision.
- **One encoder stage.** ModernBERT and Harrier are concrete models behind the `encoder` strategy, not separate cascade tiers. A task path contains one encoder tier, and its declaration selects the model.

---

## Task heads and the multi-task cascade

The multi-task cascade is OvenRouter's core architecture. A task head defines **what the system should infer**. The cascade defines **how that task obtains an answer**. Tiers provide reusable readings; task-specific contracts and policies decide whether those readings resolve a task.

This separation lets an organization add inference tasks without creating a new router or a separate copy of every tier implementation. It also lets tasks use different paths and different resolution criteria while sharing the execution resources that make sense to share.

### What a task head defines

A task head defines:

- A stable task ID and the question the task answers.
- Its output contract, such as a set of labels or a taxonomy-backed classification.
- Its ordered list of `TierName` values.
- Task-specific resolution policies for the tiers on its path.
- Its fallback behavior when no tier resolves the task.

The tasks do not need to share an output type or label space. One task can classify a prompt into a help-desk taxonomy while another makes a binary routing decision. A further task can assess urgency or another operational attribute, provided the configured scorer supports that task's output contract.

A task head is a configured inference contract, not a guarantee that a model already knows how to produce its output. Adding a model-backed task also requires a compatible scoring head and model-side support, plus appropriate data, calibration, and evaluation.

### Shared tier registry and execution graph

The available tier strategies are reusable definitions. `TierRegistry` catalogs those definitions by `TierName`; it does not own tier instances and does not assign instance IDs.

Each task owns an ordered `Cascade` of `TierName` values. `CascadeGraph` compiles the union of configured task paths and materializes the `TierInstance` objects those paths reference. Shared tier definitions can therefore resolve to shared instances, while each task retains its own progression and policies. The graph's topological order supports stable graph construction and slot assignment; it is not a global execution barrier.

A `TierInstance` returns raw readings. The task-specific `TierPolicy` determines whether a reading resolves that task. Policies can apply confidence thresholds, per-label thresholds, `never_resolve`, strict-boundary behavior, or observe-only authority. A low-confidence reading normally passes the task to its next policy-bearing tier. When a task exhausts its path, its configured fallback applies.

The identity layers are distinct:

- `TierName` identifies an available tier definition and appears in task cascades.
- `TierId` identifies a concrete materialized tier instance.
- `Slot` identifies the instance's position in the compiled graph for execution and telemetry; it is not a tier identity.

Definitions that no configured task references remain available in the registry but are not materialized into the execution graph. A cycle in the union of task-path transitions fails validation. A task skips graph nodes absent from its own cascade and nodes without a task-specific policy, and continues to the next policy-bearing node on its ordered path. Resolution removes the task from the run; exhaustion applies its fallback.

`TierId` is hash-derived when the graph materializes an instance. The hash covers the tier name and its behavior-determining configuration (inference runtime, model-related configuration, loaded artifact content). Endpoint and timeout are deployment details and are not part of identity. The graph's topological projection of the task-path union supports stable presentation and `Slot` assignment; the runner advances each task along its own path and evaluates independent ready nodes concurrently.

### Shared encoder execution

Tasks that are ready at the same shared encoder instance can be evaluated together through the `ScoreTasks` request shape. The checked-in ModernBERT sidecar implements the shared `Score` / `ScoreTasks` service contract, allowing compatible task heads to share one encoder representation pass.

Each task still resolves independently according to its own output contract and policy. If tasks reach the shared encoder at different times, the same `TierInstance` can be invoked in separate cohorts. Sharing the encoder representation does not merge the task heads or make one task's resolution policy apply to another.

### Adding a task head

Task heads are declared in `config/tasks.toml`. The current configuration demonstrates two different tasks:

```toml
[task.route]
cascade = ["rules", "fasttext", "encoder"]
labels = ["jev_capable", "needs_llm"]
fallback_label = "needs_llm"

[task.tag]
cascade = ["encoder"]
output_kind = "multiclass"
taxonomy = "../taskonomies/help_desk.json"
fallback = "defer"
```

`route` uses a multi-stage cascade for its legacy routing classification. `tag` uses the encoder for taxonomy-backed help-desk classification. The two tasks have different contracts and paths, but can share the same encoder invocation when they are ready together and the configured sidecar supports both scoring heads.

To add another task, define its task contract, select its ordered cascade, and add policies for the tier/task pairs that should be allowed to resolve it. If the task uses a model-backed tier, implement or configure the corresponding scoring head in the encoder service. Then validate the output contract and calibrate its policies against held-out examples. Merely adding a task ID to configuration does not train or create a model head.

The generic task API can execute configured task IDs independently of the completion endpoint's legacy Decision/Generative dispatcher; see [Generic task execution](#generic-task-execution).

## Tool routing

Tool routing is the first major application of the multi-task cascade. OvenRouter answers the routing question; Jev selects the appropriate tool; a generative model constructs the call; and a host-side MCP client performs the protocol interaction.

### Tool-requirement classification

The target routing task is a binary classification:

- `no_tool_required`: answer through direct generative inference.
- `tool_required`: enter the tool-selection and tool-execution path.

The classifier decides which execution path a request should enter. It does not identify a tool, produce tool arguments, or execute an invocation. A request that requires company-specific information can be `tool_required` even when the eventual answer is short or straightforward.

The target task contract is:

```toml
[task.tool_requirement]
cascade = ["rules", "fasttext", "encoder"]
output_kind = "binary"
labels = ["no_tool_required", "tool_required"]
fallback_label = "tool_required"
```

This is an illustrative target contract, **not a configuration accepted by the current `master` completion path**. The current completion handler still looks up the task named `route` and expects the legacy labels. The fallback shown here is conservative: it favors avoiding missed tool invocations at the cost of more tool-selection attempts. Production calibration must measure that tradeoff against the organization's request distribution.

A positive classification means **enter the tool-selection path**. It does not guarantee that a suitable tool exists or that Jev will select one. “No applicable tool” is a distinct downstream outcome and must not be silently reclassified as `no_tool_required`.

### Tool selection and execution

The target execution path is:

```text
Request + conversation context
              |
              v
       OvenRouter task cascade
        tool_requirement head
              |
        +-----+------+
        |            |
 no_tool_required  tool_required
        |            |
        v            v
   Direct LLM       Jev selects a tool
                         |
                         v
                 Generative model creates
                  the structured tool call
                         |
                         v
                  MCP client executes it
                         |
                         v
                     Tool result
                         |
                         v
                 Generative model forms
                    the final response
```

The selected tool and the generated invocation are separate contracts. Jev should return a stable tool identity. The generative model receives that tool's authoritative description and input schema, then generates the structured call and arguments. The host-side executor invokes the selected tool and returns its result to the model. Tool selection, call generation, execution, result handling, and any required approval remain distinct and observable steps.

### MCP compatibility

MCP is the intended integration contract for the organizational tool ecosystem. The tool catalog should preserve each server's identity, native tool name, description, and input schema. The executor should invoke tools through standard MCP protocol interactions rather than translating every integration into a vendor-specific OvenRouter API.

Docker MCP Catalog images are an important deployment target, alongside remotely hosted MCP servers and organization-built servers. Docker packaging and gateway components should remain deployment options; they should not become a proprietary replacement for MCP itself.

**This compatibility is a design requirement, not a claim about the current runtime.** The current completion path has no MCP server discovery, MCP client transport, or tool executor. Those pieces must be implemented and tested against real MCP servers before OvenRouter can claim working MCP compatibility.

### Current completion behavior

The current `master` completion path has not completed the tool-routing transition. It currently:

1. Runs the configured `route` task through the `rules`, `fasttext`, and `encoder` cascade.
2. Resolves the legacy labels `jev_capable` or `needs_llm`.
3. Dispatches `jev_capable` requests to the `decision` strategy, which calls Ollaya's typed `/api/decide` endpoint.
4. Dispatches `needs_llm` requests to the `generative` strategy, which calls Ollama's `/api/generate` endpoint.
5. Falls back from a rejected or failed Decision attempt to Generative when Generative is enabled.

The current `DecisionRunner` evaluates supplied typed questions and injects a separate Jev-eligibility question. It does **not** select a tool. The current `GenerativeRunner` sends a prompt to `/api/generate`; it does **not** generate native structured tool calls. The current runtime has no Ollaya tool-selector stage or MCP/tool executor.

## Default configuration

The runtime loads `config/router.toml` and `config/tasks.toml` by default. Override their paths with `ROUTER_CONFIG` and `TASKS_CONFIG` respectively.

The current route and tag task declarations are shown in [Adding a task head](#adding-a-task-head). Available tiers are declared separately. The order of `[[tier]]` declarations has no execution meaning; each task's cascade defines its own order.

```toml
[[tier]]
name = "rules"
strategy = "rules"
transport = "in_process"

[[tier]]
name = "fasttext"
strategy = "fasttext"
transport = "in_process"

[[tier]]
name = "encoder"
strategy = "encoder"
model = "modernbert-onnx"
model_format = "onnx"
transport = "grpc"
request_shape = "score_tasks"
```

Calibration belongs to a tier-name/task pair:

```toml
[tier_policy.rules.route]
min_confidence = 0.78
strict = true
never_resolve = ["needs_llm"]

[tier_policy.fasttext.route]
min_confidence = 0.95
never_resolve = ["needs_llm"]

[tier_policy.encoder.route]
min_confidence = 0.95
label_min_confidence = { jev_capable = 0.95, needs_llm = 0.70 }

[tier_policy.encoder.tag]
min_confidence = 0.85
```

`config/router.toml` contains deployment settings for legacy numbered tier compatibility blocks and the current `decision` and `generative` terminal strategies. Provider identity and strategy identity are separate: `decision` is currently executed by Ollaya, while `generative` defaults to Ollama and can be configured for other inference endpoints. Model identifiers such as `laya:en` and `gemma3:latest` are configuration values, not strategy names.

The `generative` terminal strategy defaults to Ollama's native `/api/generate` protocol. It can also use an OpenAI-compatible Chat Completions endpoint. Protocol, endpoint, model, bearer-token environment variable, and additional headers are deployment configuration; they do not add a cascade tier or change the `generative` strategy.

To send requests through Cloudflare AI Gateway and require Subconscious as the upstream provider:

```toml
[router.generative]
enabled = true
protocol = "open_ai_chat_completions"
endpoint = "https://api.cloudflare.com/client/v4/accounts/REPLACE_WITH_ACCOUNT_ID/ai/v1/chat/completions"
model = "deepseek-ai/deepseek-v4.1-flash-1017"
api_key_env = "CLOUDFLARE_API_TOKEN"
timeout_ms = 120000
headers = {
  "cf-aig-gateway-id" = "default",
  "cf-aig-allowed-providers" = "subconscious"
}
```

Set `CLOUDFLARE_API_TOKEN` in the router process environment; do not put credentials in the TOML file. Replace the account ID with the Cloudflare account that owns the gateway.

`cf-aig-allowed-providers` constrains the request to Subconscious, preventing a fallback provider from silently affecting provider-specific evaluations. Use Cloudflare's provider-order preference header instead when fallback is intentional. The model identifier above is the third-party catalog ID, without the `@cf/` prefix used for Cloudflare-hosted Workers AI models. Other Subconscious-compatible catalog IDs include `z-ai/glm-5.3`.

For OpenAI-compatible chat requests, OvenRouter preserves the original `messages` array, including assistant `tool_calls` and tool replies with `tool_call_id`. It also forwards request-level generation options such as `tools`, `tool_choice`, temperature, and token limits. Prompt-only requests become a single user message. The existing Ollama protocol and its default configuration remain unchanged.

The numbered `[router.tierN]` settings, environment variables, and numbered telemetry fields are compatibility surfaces. Named tier definitions and task-owned cascades are the current configuration model.

## Tier strategies


The router uses five canonical strategies: `rules`, `fasttext`, `encoder`, `decision`, and `generative`. The first three are cascade strategies compiled into the task-owned graph. `decision` and `generative` are terminal dispatch strategies selected after route classification; they are not cascade tiers and have no `TierId`.

### Cascade tiers


A task chooses the strategy instances it needs by naming tiers in its own cascade. Each tier returns either a resolved reading or a pass-through.

- **`rules`:** deterministic, in-process evaluation. Aho-Corasick automata and fuzzy token matching scan the payload for exact positional, fuzzy-token, imperative-zone, prefix, and polarity signals. Competing intent is an explicit state: when strong generative cues conflict with Jev discriminative signals, the tier defers rather than guessing. Closed-form requests, such as arithmetic, take a deterministic fast path that skips model inference.
- **`fasttext`:** learned subword classification through the native FastText binding. Subword features make it robust to typos, inflections, and keyword variation. It exposes the full probability distribution, and its policy thresholds are calibrated against held-out labeled data. Set the model path with `FASTTEXT_MODEL`; otherwise the runtime falls back to the checked-in `models/tier2_small.bin` or `models/tier2.bin`.
- **`encoder`:** model-backed evaluation through the configured encoder runtime and transport. The tier declaration names the concrete `model` and its `model_format`. The router passes that identifier to the sidecar over gRPC metadata, and the sidecar rejects a request when its loaded model does not match. With `request_shape = "score_tasks"`, the sidecar encodes the prompt once and evaluates every requested task head against the shared representation. Harrier can replace ModernBERT by changing the encoder tier's `model`, `model_format`, and endpoint.

### Terminal strategies


- **`decision`:** typed decision execution. The dispatcher sends the request's `state` and `questions` to the configured Decision provider. Today that provider is Ollaya, with the model configured separately (default `laya:en`). Ollaya evaluates the caller's typed questions plus an injected Jev-eligibility question in one request. A rejected or failed attempt proceeds to `generative` when that strategy is enabled.
- **`generative`:** open-ended generation, synthesis, and reasoning, plus anything Decision rejects or cannot serve. Today that provider is Ollama, with the model configured separately (default `gemma3:latest`).

Every attempted terminal strategy is recorded in order. A separate final-result record identifies the strategy, provider, model, and status that produced the caller's response, or the terminal failure if none did.

### Strategy and provider ontology


The `Strategy` enum has exactly five values: `rules`, `fasttext`, `encoder`, `decision`, and `generative`. Ollaya and Ollama are provider identities, not strategies. Model IDs such as `laya:en` and `gemma3:latest` are neither strategies nor providers.

### Latency budget and target coverage


Latency figures are per-tier p99 budgets. Coverage figures are **design targets** for the share of traffic each tier should resolve, not measurements. Actual values depend on the traffic mix.

| Strategy   | Execution                         | p99 budget     | Target coverage |
| ---------- | --------------------------------- | -------------- | --------------- |
| `rules`    | `regex::RegexSet` and hash maps   | < 0.1 ms       | 25% to 35%      |
| `fasttext` | FastText subword (`libfasttext`)  | 0.2 ms to 0.4 ms | 40% to 50%    |
| `encoder`  | Configured model via gRPC         | TBD            | TBD             |

The 5 ms target applies to requests resolved by the cascade strategies within their measured budgets.

## Repository layout


```
src/
  main.rs               Gateway entry point, env overrides, logging setup
  config/               Configuration loader and serde schemas
  pipeline/             Task-agnostic cascade engine
    task.rs             Task contracts, raw readings, tier/task resolution policies
    registry.rs         TierRegistry: available Tier definitions keyed by TierName
    cascade.rs          Task-owned TierName paths; CascadeGraph compiles the DAG
    tier.rs             Tier definitions, hash identities, TierInstances
    runner.rs           CascadeRunner: concurrent task-path frontiers over shared instances
    config.rs           config/tasks.toml loader
    tagger.rs           CascadeTagger: category tagging on the shared tiers
  router/               Completion path and downstream dispatch
    cascade.rs          Route cascade orchestration
    tier1_runner.rs     Rules evaluator
    tier2_runner.rs     FastText evaluator
    grpc_scorer.rs      Encoder gRPC client
    dispatch.rs         Terminal strategy dispatch
    decision_runner.rs  Typed Jev decision execution (Ollaya)
    generative_runner.rs  Generative execution (Ollama)
    downstream.rs       Downstream provider plumbing
    service.rs          HTTP service
    task_api.rs         POST /v1/tasks and run polling
  tier3/                Evaluator trait, calibration, in-process and remote engines
    trait.rs  calibration.rs
    inprocess/          fasttext, modernbert, harrier, oryn
    remote/             gRPC client and generated bindings
  tagging.rs  telemetry.rs  normalize.rs  legacy_tiers.rs
config/                 router.toml, tasks.toml, tier1.toml, per-environment overrides
proto/tier3.proto       Encoder sidecar service contract
sidecars/               common, modernbert, harrier, oryn, stub (Python gRPC servers)
platform/clickhouse/init/   Migrations 001 to 006 with smoke SQL and fixtures
calibration/            FastText training and calibration data and scripts
evals/  examples/       Tier 1 and Tier 2 evaluation harnesses
taskonomies/            Taxonomies, including help_desk.json
tests/                  router, sidecars, clickhouse, e2e, golden
```

## HTTP API

The gateway exposes the following endpoints:

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Liveness check |
| `POST` | `/v1/completions` | Prompt or typed-decision completion |
| `POST` | `/v1/chat/completions` | Chat-message completion; returns an OpenAI-style chat response |
| `POST` | `/v1/decisions` | Compatibility alias to the completion handler |
| `POST` | `/v1/tasks` | Run selected configured task heads |
| `GET` | `/v1/tasks/{run_id}` | Poll the remaining task results |

### Prompt completion

```bash
curl -s http://127.0.0.1:8080/v1/completions \
  -H 'content-type: application/json' \
  -d '{"prompt":"Summarize the incident report.","stream":false}'
```

### Chat completion

```bash
curl -s http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"messages":[{"role":"user","content":"Summarize the incident report."}],"stream":false}'
```

The current implementation rejects `stream: true`. For chat requests, it currently classifies using the latest user message, while the generative fallback receives the serialized conversation. This context mismatch is a known limitation and must be addressed as part of context-aware tool-requirement classification.

### Typed decision request

A typed request must provide both `state` and `questions`:

```bash
curl -s http://127.0.0.1:8080/v1/decisions \
  -H 'content-type: application/json' \
  -d '{
    "state":"Is 2 + 2 equal to 4?",
    "questions":{
      "answer":{
        "type":"choice",
        "instructions":"Does the statement hold?",
        "criteria":{
          "yes":"The statement is true.",
          "no":"The statement is false."
        }
      }
    }
  }'
```

This endpoint currently uses the legacy Decision/Generative behavior. It is not the future tool-selection endpoint.

### Generic task execution

`POST /v1/tasks` runs configured task IDs without invoking the completion endpoint's Decision/Generative dispatcher:

```bash
curl -s http://127.0.0.1:8080/v1/tasks \
  -H 'content-type: application/json' \
  -d '{
    "prompt":"Evaluate this support request.",
    "tasks":["tag"],
    "required_tasks":["tag"]
  }'
```

Every task ID must correspond to a `[task.<id>]` profile in `config/tasks.toml`. `required_tasks` must be a non-empty subset of `tasks`; when omitted, all selected tasks are required. When all selected tasks are required, the endpoint returns the complete result immediately. When only a subset is required, it returns that subset with a `run_id` and `pending_tasks`; poll `GET /v1/tasks/{run_id}` for the remaining results. Polling returns HTTP `202` while the run is pending and HTTP `200` when complete. Stored task runs expire after 15 minutes.

### Request correlation

The completion endpoints accept `X-Request-ID` as a UUID header and an optional JSON `request_id` for compatibility. If both are supplied, they must match. If neither is supplied, the router generates a UUIDv4. Malformed, duplicated, or conflicting IDs receive HTTP `400`. The resolved ID is echoed in the response's `X-Request-ID` header and propagated to current downstream calls and telemetry.

## Build and run

### Prerequisites

- A stable Rust toolchain.
- A C/C++ build toolchain and `clang` for the native FastText dependency.
- `pkg-config`.

On macOS:

```bash
xcode-select --install
```

On Debian or Ubuntu:

```bash
sudo apt-get install build-essential clang pkg-config
```

Build and test:

```bash
cargo build --release
cargo test --all-targets
```

For best SIMD performance, build with native CPU features:

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

Binaries built with `target-cpu=native` are not portable across CPU generations. Build on, or for, the deployment hardware.

Run the gateway:

```bash
cargo run --release
```

The default bind address is `127.0.0.1:8080`. Set `ROUTER_BIND` to change it. The default configuration paths are `config/router.toml` and `config/tasks.toml`.

The encoder tier is a separate gRPC service. The checked-in ModernBERT sidecar is started separately and listens on port `50052` by default:

```bash
python3 -m pip install -r sidecars/modernbert/requirements.txt
python3 sidecars/modernbert/server.py
```

Configure its endpoint, model format, model identifier, and timeout on the tier definition or through the supported tier environment overrides. Ensure the sidecar has loaded the same model identifier declared by the router; the encoder request carries model identity to the sidecar for validation. Model files are deployment artifacts and must match the model and tokenizer expected by the sidecar.

### Model artifacts


| Artifact                                    | Used by    | Produced by                                              |
| ------------------------------------------- | ---------- | -------------------------------------------------------- |
| `models/tier2.bin` (or `tier2_small.bin`)   | `fasttext` | `calibration/make_fasttext_train.py` plus FastText training |
| `models/modernbert-base/model_int8.onnx`    | `encoder`  | `scripts/export_modernbert_encoder.py` and Int8 quantization |
| `models/modernbert-base/tokenizer.json`     | `encoder`  | Tokenizer matching the ModernBERT ONNX model             |

The ModernBERT sidecar needs a valid ONNX sequence-classification model and matching tokenizer, and fails at startup if either file is empty. Override the paths with `MODERNBERT_ONNX_PATH` and `MODERNBERT_TOKENIZER_PATH`, the port with `MODERNBERT_PORT`, and the Jev class index with `MODERNBERT_JEV_LABEL_INDEX` (default `1`). A retrained model invalidates its calibrated thresholds, so recalibrate against a held-out set after every retrain.

### Principal runtime settings

| Setting | Purpose | Default / source |
| :--- | :--- | :--- |
| `ROUTER_CONFIG` | Router deployment configuration | `config/router.toml` |
| `TASKS_CONFIG` | Task, tier, and policy configuration | `config/tasks.toml` |
| `ROUTER_BIND` | HTTP listen address | `127.0.0.1:8080` |
| `FASTTEXT_MODEL` | FastText model override | Existing model-path fallback in `main.rs` |
| `TIER1_CONFIG` | Rules configuration override | `config/tier1.toml` |
| `MODERNBERT_ENDPOINT` | Encoder sidecar gRPC address | `http://[::1]:50052` |
| `TIER4_HARRIER_ENDPOINT` | Harrier sidecar gRPC address | Falls back to `TIER3_ENDPOINT` |
| `DECISION_ENDPOINT` | Current Decision provider endpoint | `http://127.0.0.1:11435/api/decide` |
| `DECISION_MODEL` | Current Decision model | `laya:en` |
| `GENERATIVE_ENDPOINT` | Current Generative provider endpoint | `http://127.0.0.1:11434/api/generate` |
| `GENERATIVE_MODEL` | Current Generative model | `gemma3:latest` |
| `TAGGER_OLLAMA_URL` | Ollama endpoint for the tagger | `http://127.0.0.1:11434` |
| `TAGGER_MODEL` | Tagger fallback model | `qwen3:1.7b` |
| `CLICKHOUSE_URL` | ClickHouse HTTP endpoint | `http://127.0.0.1:8123` |
| `RUST_LOG` | Tracing verbosity | `info` |

Tier endpoint and timeout overrides depend on the tier's configured model format. Prefer named tier settings in `config/tasks.toml`; the numbered `[router.tierN]` and environment settings exist for backward compatibility.

## Testing and validation

Run the deterministic Rust suite first:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

The repository also contains integration and acceptance checks:

```bash
bash tests/clickhouse/migration-smoke.sh
bash tests/e2e/it-support-live.sh
bash scripts/smoke-jev-ch.sh
```

The Tier 1 and Tier 2 evaluation harnesses are Cargo examples:

```
cargo run --example eval_tier1
cargo run --example eval_tier2
```

The Tier 1 eval reads `evals/tier1/cases.jsonl` and reports Jev precision, coverage, LLM-verdict precision, and deferred cases. Review false Jev commits before changing Tier 1 thresholds or patterns. The Tier 2 eval reads `calibration/ft_valid.txt`, sweeps Jev precision and coverage across confidence thresholds with 95% Wilson intervals, checks for normalized prompt overlap with `calibration/ft_train.txt`, and lists false Jev commits at the current threshold. To evaluate an independent labeled set, pass `--cases` with its source via `--training-cases`.

For a source-held-out stress test, train without one exemplar file and write generated artifacts outside the repository:

```
python3 calibration/make_fasttext_train.py \
  --holdout-source calibration/exemplars_ac-ct.jsonl \
  --output-dir /tmp/tier2-source-holdout
cargo run --example eval_tier2 -- \
  --model /tmp/tier2-source-holdout/tier2.bin \
  --cases /tmp/tier2-source-holdout/ft_holdout.txt \
  --training-cases /tmp/tier2-source-holdout/ft_train.txt
```

This checks cross-source generalization. The held-out prompts come from the same exemplar collection, so it does not measure independent production performance.

The ClickHouse migration smoke uses a scratch database, applies migrations 001 to 006, and verifies historical strategy and provider normalization. The live IT-support smoke requires the router, configured Ollaya and Ollama models, and ClickHouse to be available. The Jev/ClickHouse smoke is a separate arithmetic acceptance path. These tests exercise the current implementation; they do not demonstrate the not-yet-implemented tool-selection workflow.

For performance work, measure each tier in isolation first, then the full cascade, on the intended deployment hardware with production build flags. Report p50, p99, and p99.9 rather than means, and the fraction of requests resolved at each tier, against a representative traffic mix. Do not treat historical target percentages or an unmeasured latency target as a production guarantee.

## Observability

The router uses `tracing` for local diagnostics. Completed route records are sent through a bounded background channel, appended as JSON Lines to `logs/routing_capture.jsonl`, and inserted into ClickHouse's `route_records_raw` table. The capture includes the request ID, input prompt, task decisions, per-tier outcomes, ordered downstream dispatch attempts, and final result. ClickHouse insert failures do not block the completion response; the local JSONL spool is retained.

Tagging writes its own local JSONL spool under `logs/` and can insert tag records into ClickHouse. Cascade tagging and joint route/tag encoder scoring are configurable through the pipeline settings in `config/tasks.toml`.

The primary health signal is the resolved-at-tier distribution over time. A shift of traffic toward the encoder stage and terminal execution indicates drift in thresholds, models, or the input distribution, and both cost and tail latency will rise with it.

Verbosity is controlled by `RUST_LOG` (default `info`). An invalid value fails startup with a configuration error. Trace-level logging adds overhead and distorts latency measurements, so benchmark and deploy at `info` or higher.

| Value                                | Effect                                                              |
| ------------------------------------ | ------------------------------------------------------------------- |
| `RUST_LOG=info`                      | Normal operation and production                                     |
| `RUST_LOG=info,cascade_router=debug` | Router decision detail on top of `info`                             |
| `RUST_LOG=warn`                      | Warnings and errors only                                            |
| `RUST_LOG=trace,h2=warn,hyper=warn`  | Full router trace with `h2` and `hyper` silenced, for short debugging sessions |

**Privacy and retention:** captured prompts and responses are written verbatim. Restrict access to the log directory and ClickHouse tables, define retention and cleanup, and avoid sending secrets or regulated data unless the deployment's data-handling controls permit it. The local capture writer appends to its spool; configure external rotation and retention.

## Failure modes and fallback behavior


- **Tier pass-through:** low confidence is the normal escalation path, not an error.
- **Model load failure at startup:** the router fails fast. Disabling a tier is an explicit configuration choice.
- **Encoder timeout or RPC failure:** passes through to the task's fallback.
- **Decision rejection or failure:** recorded, then falls through to Generative when enabled.
- **Generative unavailable:** returns an explicit gateway error. The record preserves every attempted strategy and the terminal failure.
- **Disabled required strategy, or both providers failing:** explicit gateway error.
- **ClickHouse insert failure:** logged and non-blocking. The local JSONL spool is retained for manual replay.

## Known limitations and transition work

- The current route task still predicts `jev_capable` versus `needs_llm`; the binary tool-requirement task is not yet wired into the completion runtime.
- Current Ollaya integration performs typed decision evaluation and Jev-eligibility checking. It does not select tools.
- Current generative integration uses Ollama's `/api/generate`; it does not emit structured tool calls.
- There is no current MCP server discovery, MCP client transport, or tool executor in the completion path.
- The chat completion classifier currently receives only the latest user message, not the full conversation state.
- Streaming responses are rejected.
- The current model and threshold settings are workload-dependent. Retraining or changing a model requires recalibration and renewed evaluation.
- Capture spools contain raw request/response content and need an explicit operational retention policy.

The tool-routing implementation needs to add the binary tool-requirement task, route positive results through Jev tool selection, pass the selected tool schema to a generative model capable of structured tool-call generation, execute that call through the configured MCP client, and return the result to the model. The classifier, selector, call generator, and executor must retain distinct request/response contracts and observable outcomes.

## Extending the router


To add an evaluator engine:

1. Add an implementation under `src/tier3/inprocess/`, or a remote one under `src/tier3/remote/`.
2. Implement the evaluator trait in `src/tier3/trait.rs`, returning raw readings with confidence scores.
3. Register the engine name in the configuration schema in `src/config/schema.rs`.
4. Wire selection in the corresponding runner under `src/router/` or in `src/pipeline/tier.rs`.
5. Add threshold-boundary tests and, for hot-path changes, before/after benchmarks.

Engines should avoid allocating on the per-request path and keep their documented p99 within the tier's budget. For model-backed engines served over gRPC, add a sidecar under `sidecars/` that implements the `Score` and `ScoreTasks` contract in `proto/tier3.proto`.

## Contributing

1. Open an issue describing the change before starting large work.
2. Keep task contracts separate from tier implementations and confidence policies.
3. Keep tier definitions separate from materialized tier instances and task execution order.
4. Add tests for threshold boundaries, pass-through, fallback, context handling, and downstream failure paths.
5. For hot-path changes, include before/after benchmarks on representative hardware.
6. Run formatting, linting, and the relevant integration smoke tests before opening a pull request.

## License

See the `LICENSE` file in the repository root.
