// src/router/generative_runner.rs

use super::downstream::DownstreamError;
use crate::config::GenerativeProtocol;
use serde_json::{json, Map, Value};
use std::{collections::BTreeMap, time::{Duration, Instant}};

#[derive(Clone)]
pub struct GenerativeRunner {
    client: reqwest::Client,
    endpoint: String,
    model: String,
    protocol: GenerativeProtocol,
    api_key: Option<String>,
    headers: BTreeMap<String, String>,
}

impl GenerativeRunner {
    /// Preserve the existing Ollama constructor for callers that use the native protocol.
    pub fn new(endpoint: String, model: String, timeout: Duration) -> Result<Self, reqwest::Error> {
        Self::with_config(
            endpoint,
            model,
            timeout,
            GenerativeProtocol::OllamaGenerate,
            None,
            BTreeMap::new(),
        )
    }

    pub fn with_config(
        endpoint: String,
        model: String,
        timeout: Duration,
        protocol: GenerativeProtocol,
        api_key: Option<String>,
        headers: BTreeMap<String, String>,
    ) -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder().timeout(timeout).build()?;
        Ok(Self {
            client,
            endpoint,
            model,
            protocol,
            api_key,
            headers,
        })
    }

    pub async fn invoke(
        &self,
        request_id: &str,
        prompt: &str,
    ) -> Result<(Value, Duration), DownstreamError> {
        self.invoke_with_messages(request_id, prompt, None, None).await
    }

    /// Invoke the configured protocol. OpenAI-compatible endpoints receive the
    /// original chat messages when the caller has them; prompt-only requests are
    /// represented as a single user message.
    pub async fn invoke_with_messages(
        &self,
        request_id: &str,
        prompt: &str,
        messages: Option<&Value>,
        options: Option<&Map<String, Value>>,
    ) -> Result<(Value, Duration), DownstreamError> {
        let start = Instant::now();
        let payload = match self.protocol {
            GenerativeProtocol::OllamaGenerate => json!({
                "model": &self.model,
                "prompt": prompt,
                "stream": false
            }),
            GenerativeProtocol::OpenAiChatCompletions => {
                let messages = match messages {
                    Some(Value::Array(messages)) => Value::Array(messages.clone()),
                    Some(_) => {
                        return Err(DownstreamError::InvalidResponse(
                            "OpenAI-compatible messages must be a JSON array".into(),
                        ));
                    }
                    None => json!([{"role": "user", "content": prompt}]),
                };
                json!({
                    "model": &self.model,
                    "messages": messages,
                    "stream": false
                })
            }
        };
        let mut payload = payload;
        if self.protocol == GenerativeProtocol::OpenAiChatCompletions {
            if let (Some(options), Some(object)) = (options, payload.as_object_mut()) {
                for (name, value) in options {
                    if !matches!(name.as_str(), "model" | "messages" | "stream") {
                        object.insert(name.clone(), value.clone());
                    }
                }
            }
        }

        let mut request = self.client.post(&self.endpoint);
        for (name, value) in &self.headers {
            request = request.header(name.as_str(), value.as_str());
        }
        request = request.header("X-Request-ID", request_id);
        if let Some(api_key) = self.api_key.as_deref() {
            request = request.bearer_auth(api_key);
        }

        let response = request
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    DownstreamError::Timeout
                } else {
                    DownstreamError::Transport(e.to_string())
                }
            })?;

        if let Some(log_id) = response
            .headers()
            .get("cf-aig-log-id")
            .and_then(|value| value.to_str().ok())
        {
            tracing::info!(
                request_id,
                cf_aig_log_id = log_id,
                "received Cloudflare AI Gateway log correlation ID"
            );
        }

        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(DownstreamError::HttpStatus(status.as_u16(), text));
        }

        let mut body = response
            .json::<Value>()
            .await
            .map_err(|e| DownstreamError::Transport(e.to_string()))?;

        match self.protocol {
            GenerativeProtocol::OllamaGenerate => {
                if let Some(object) = body.as_object_mut() {
                    object.remove("context");
                }
            }
            GenerativeProtocol::OpenAiChatCompletions => {
                if !body.get("choices").is_some_and(Value::is_array) {
                    return Err(DownstreamError::InvalidResponse(
                        "OpenAI-compatible response must contain a choices array".into(),
                    ));
                }
            }
        }

        Ok((body, start.elapsed()))
    }
}

#[cfg(test)]
mod tests {
    use super::GenerativeRunner;
    use crate::config::GenerativeProtocol;
    use serde_json::{json, Value};
    use std::{collections::BTreeMap, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn capture_request(
        body: &'static str,
    ) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut request = Vec::with_capacity(8192);
                let mut buffer = [0u8; 2048];
                loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..n]);

                    if let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..header_end]);
                        let content_length = headers.lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                if name.eq_ignore_ascii_case("content-length") {
                                    value.trim().parse::<usize>().ok()
                                } else {
                                    None
                                }
                            })
                            .unwrap_or(0);
                        if request.len() >= header_end + 4 + content_length {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&request).to_string();
                let _ = tx.send(text);
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (format!("http://{address}/"), rx)
    }

    #[tokio::test]
    async fn openai_compatible_request_preserves_messages_and_sends_configured_headers() {
        let response = r#"{"id":"chatcmpl-test","object":"chat.completion","model":"deepseek-ai/deepseek-v4.1-flash-1017","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]}"#;
        let (endpoint, request_rx) = capture_request(response).await;
        let runner = GenerativeRunner::with_config(
            endpoint,
            "deepseek-ai/deepseek-v4.1-flash-1017".into(),
            Duration::from_secs(2),
            GenerativeProtocol::OpenAiChatCompletions,
            Some("test-cloudflare-token".into()),
            BTreeMap::from([(
                "cf-aig-allowed-providers".into(),
                "subconscious".into(),
            )]),
        )
        .unwrap();
        let messages = json!([
            {"role": "system", "content": "Keep answers concise."},
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_lookup",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"}
                }]
            },
            {"role": "tool", "tool_call_id": "call_lookup", "content": "lookup result"},
            {"role": "user", "content": "Say hello."}
        ]);
        let options = json!({
            "tools": [{
                "type": "function",
                "function": {
                    "name": "lookup",
                    "description": "Look up a record",
                    "parameters": {"type": "object", "properties": {}}
                }
            }],
            "tool_choice": "auto",
            "temperature": 0.25,
            "max_tokens": 512
        });

        let (body, _) = runner
            .invoke_with_messages(
                "request-123",
                "Say hello.",
                Some(&messages),
                options.as_object(),
            )
            .await
            .unwrap();

        assert!(body["choices"].is_array());
        let request = request_rx.await.unwrap();
        let lower = request.to_ascii_lowercase();
        assert!(lower.contains("authorization: bearer test-cloudflare-token"));
        assert!(lower.contains("cf-aig-allowed-providers: subconscious"));
        assert!(lower.contains("x-request-id: request-123"));

        let request_body = request.split("\r\n\r\n").nth(1).unwrap();
        let payload: Value = serde_json::from_str(request_body).unwrap();
        assert_eq!(payload["model"], "deepseek-ai/deepseek-v4.1-flash-1017");
        assert_eq!(payload["messages"], messages);
        assert_eq!(payload["tools"], options["tools"]);
        assert_eq!(payload["tool_choice"], "auto");
        assert_eq!(payload["temperature"], 0.25);
        assert_eq!(payload["max_tokens"], 512);
        assert_eq!(payload["stream"], false);
    }

    #[tokio::test]
    async fn prompt_only_openai_request_becomes_a_user_message() {
        let response = r#"{"choices":[{"message":{"role":"assistant","content":"hello"}}]}"#;
        let (endpoint, request_rx) = capture_request(response).await;
        let runner = GenerativeRunner::with_config(
            endpoint,
            "test-model".into(),
            Duration::from_secs(2),
            GenerativeProtocol::OpenAiChatCompletions,
            None,
            BTreeMap::new(),
        )
        .unwrap();

        runner.invoke("request-456", "Say hello.").await.unwrap();

        let request = request_rx.await.unwrap();
        let request_body = request.split("\r\n\r\n").nth(1).unwrap();
        let payload: Value = serde_json::from_str(request_body).unwrap();
        assert_eq!(payload["messages"], json!([{"role": "user", "content": "Say hello."}]));
    }

    #[tokio::test]
    async fn ollama_protocol_keeps_its_native_payload() {
        let response = r#"{"response":"hello","context":[1,2]}"#;
        let (endpoint, request_rx) = capture_request(response).await;
        let runner = GenerativeRunner::new(
            endpoint,
            "gemma3:latest".into(),
            Duration::from_secs(2),
        )
        .unwrap();

        let (body, _) = runner.invoke("request-789", "Say hello.").await.unwrap();

        assert_eq!(body, json!({"response":"hello"}));
        let request = request_rx.await.unwrap();
        let request_body = request.split("\r\n\r\n").nth(1).unwrap();
        let payload: Value = serde_json::from_str(request_body).unwrap();
        assert_eq!(payload["prompt"], "Say hello.");
        assert_eq!(payload["model"], "gemma3:latest");
    }
}
