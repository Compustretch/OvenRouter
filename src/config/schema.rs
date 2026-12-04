use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub router: RouterConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouterConfig {
    #[serde(default)]
    pub tier1: TierConfig,
    #[serde(default)]
    pub tier2: TierConfig,
    #[serde(default)]
    pub tier3: TierConfig,
    #[serde(default)]
    pub tier4: TierConfig,
    /// Terminal typed-decision execution through Ollaya.
    #[serde(default)]
    pub decision: ExecutionConfig,
    /// Terminal generative execution through the configured provider (Ollama by default).
    #[serde(default)]
    pub generative: ExecutionConfig,
}

impl RouterConfig {
    /// Settings for the four historical cascade ordinals only.
    pub fn legacy_tier(&self, ordinal: u8) -> Option<&TierConfig> {
        match ordinal {
            1 => Some(&self.tier1),
            2 => Some(&self.tier2),
            3 => Some(&self.tier3),
            4 => Some(&self.tier4),
            _ => None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct TierConfig {
    #[serde(default)]
    pub enabled: bool,
    /// gRPC scorer endpoint for encoder tiers.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Per-call timeout cap in milliseconds for gRPC scorer tiers.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Wire protocol for the terminal generative executor.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GenerativeProtocol {
    /// Ollama's native /api/generate request and response format.
    #[default]
    OllamaGenerate,
    /// OpenAI-compatible Chat Completions request and response format.
    OpenAiChatCompletions,
}

/// Configuration for a terminal execution strategy. Provider and model identity
/// are deployment settings; they are deliberately separate from Strategy.
#[derive(Debug, Default, Deserialize)]
pub struct ExecutionConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Protocol used by the generative executor. Decision keeps its default and ignores this.
    #[serde(default)]
    pub protocol: GenerativeProtocol,
    /// Environment variable containing the bearer token for OpenAI-compatible endpoints.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Additional HTTP headers sent with every generative request.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}
