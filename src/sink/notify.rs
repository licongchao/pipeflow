//! Notify sink for sending alerts via email, webhook, or Telegram.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;

#[cfg(feature = "redis")]
use redis::aio::ConnectionManager;

use crate::config::{SystemNotifySilenceBackend, SystemNotifySilenceConfig};
use crate::error::{Error, Result};
use crate::message::{Message, SharedMessage};
use crate::sink::Sink;
use crate::source::system::{Notify, NotifySeverity};
use crate::transform::value::ValueSource;

#[cfg(feature = "http-client")]
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
#[cfg(feature = "http-client")]
use reqwest::{Client, Method, Url};

#[cfg(feature = "notify")]
use lettre::message::Mailbox;
#[cfg(feature = "notify")]
use lettre::transport::smtp::authentication::Credentials;
#[cfg(feature = "notify")]
use lettre::{AsyncSmtpTransport, AsyncTransport, Message as EmailMessage, Tokio1Executor};

fn default_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_webhook_body() -> WebhookBody {
    WebhookBody::Full
}

fn default_telegram_api_base() -> String {
    "https://api.telegram.org".to_string()
}

fn default_security() -> SmtpSecurity {
    SmtpSecurity::StartTls
}

fn severity_label(severity: NotifySeverity) -> &'static str {
    match severity {
        NotifySeverity::Info => "info",
        NotifySeverity::Warning => "warning",
        NotifySeverity::Error => "error",
        NotifySeverity::Critical => "critical",
    }
}

fn parse_notify(msg: &Message) -> Option<Notify> {
    serde_json::from_value::<Notify>(msg.payload.clone()).ok()
}

fn default_message_text(msg: &Message) -> String {
    if let Some(notify) = parse_notify(msg) {
        let mut text = format!(
            "[{}] {}: {}",
            severity_label(notify.severity),
            notify.name,
            notify.message
        );

        if !notify.labels.is_empty() {
            let mut labels: Vec<_> = notify.labels.iter().collect();
            labels.sort_by(|a, b| a.0.cmp(b.0));
            let formatted = labels
                .into_iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect::<Vec<_>>()
                .join(", ");
            text.push_str(&format!(" | labels: {}", formatted));
        }

        return text;
    }

    match &msg.payload {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn default_subject(msg: &Message) -> String {
    if let Some(notify) = parse_notify(msg) {
        return format!("[{}] {}", severity_label(notify.severity), notify.name);
    }
    "Pipeflow notification".to_string()
}

fn default_silence_key(msg: &Message) -> String {
    if let Some(notify) = parse_notify(msg) {
        let mut labels: Vec<_> = notify.labels.iter().collect();
        labels.sort_by(|a, b| a.0.cmp(b.0));
        let formatted = labels
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join(",");
        return format!(
            "{}|{}|{}|{}",
            severity_label(notify.severity),
            notify.name,
            notify.message,
            formatted
        );
    }

    match &msg.payload {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn resolve_silence_key(template: Option<&ValueSource>, msg: &Message) -> String {
    let resolved = template
        .map(|s| s.resolve_to_string(msg, || default_silence_key(msg)))
        .unwrap_or_else(|| default_silence_key(msg));

    if resolved.trim().is_empty() {
        return default_silence_key(msg);
    }

    resolved
}

fn compile_template(value: Option<String>, label: &str) -> Result<Option<ValueSource>> {
    ValueSource::compile_optional(value.as_deref())
        .map_err(|e| Error::config(format!("notify sink invalid {}: {}", label, e)))
}

/// Notify sink configuration (email, webhook, telegram).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "provider", rename_all = "lowercase")]
pub enum NotifySinkConfig {
    /// Send notifications via SMTP email
    Email(EmailNotifyConfig),
    /// Send notifications to a webhook endpoint
    Webhook(WebhookNotifyConfig),
    /// Send notifications to a Telegram bot/chat
    Telegram(TelegramNotifyConfig),
}

/// Webhook payload format
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookBody {
    /// Send the message payload as-is
    Payload,
    /// Send payload + metadata + text
    Full,
}

/// Webhook notify configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookNotifyConfig {
    /// Target URL
    pub url: String,
    /// HTTP method (POST, PUT, PATCH)
    #[serde(default = "default_method")]
    pub method: String,
    /// Optional request headers
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Request timeout
    #[serde(default = "default_timeout", with = "humantime_serde")]
    pub timeout: Duration,
    /// Body format
    #[serde(default = "default_webhook_body")]
    pub body: WebhookBody,
    /// Optional message template (used in Full payload)
    #[serde(default)]
    pub message: Option<String>,
    /// Optional silence config
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silence: Option<SilenceConfigDetail>,
}

fn default_method() -> String {
    "POST".to_string()
}

/// Telegram notify configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramNotifyConfig {
    /// Bot token
    pub bot_token: String,
    /// Target chat ID
    pub chat_id: String,
    /// Optional API base URL (for testing or proxies)
    #[serde(default = "default_telegram_api_base")]
    pub api_base_url: String,
    /// Optional parse mode (MarkdownV2, HTML)
    #[serde(default)]
    pub parse_mode: Option<String>,
    /// Disable link previews
    #[serde(default)]
    pub disable_web_page_preview: Option<bool>,
    /// Request timeout
    #[serde(default = "default_timeout", with = "humantime_serde")]
    pub timeout: Duration,
    /// Optional message template
    #[serde(default)]
    pub message: Option<String>,
    /// Optional silence config
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silence: Option<SilenceConfigDetail>,
}

/// Email notify configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmailNotifyConfig {
    /// SMTP configuration
    pub smtp: SmtpConfig,
    /// From address
    pub from: String,
    /// Recipient list
    pub to: Vec<String>,
    /// Optional subject template
    #[serde(default)]
    pub subject: Option<String>,
    /// Optional message template
    #[serde(default)]
    pub message: Option<String>,
    /// Optional silence config
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silence: Option<SilenceConfigDetail>,
}

/// Silence configuration for a notify sink.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SilenceConfigDetail {
    /// Silence window (e.g. "2h")
    #[serde(default, with = "humantime_serde::option")]
    pub window: Option<Duration>,
    /// Silence backend override
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<SilenceBackendConfig>,
    /// Silence key template override
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Redis settings when backend is redis
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redis: Option<SilenceRedisConfig>,
}

/// Silence backend options for notify sinks.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SilenceBackendConfig {
    /// In-memory silence backend
    #[default]
    Memory,
    /// Redis-backed silence backend
    Redis,
}

/// Redis settings for notify silence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SilenceRedisConfig {
    /// Redis connection URL
    pub url: String,
    /// Redis key prefix for silence keys
    #[serde(default = "default_silence_redis_prefix")]
    pub key_prefix: String,
}

fn default_silence_redis_prefix() -> String {
    "pipeflow:notify:silence:".to_string()
}

/// SMTP configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmtpConfig {
    /// SMTP server hostname
    pub server: String,
    /// SMTP port (defaults to provider default)
    #[serde(default)]
    pub port: Option<u16>,
    /// Username for SMTP auth
    #[serde(default)]
    pub username: Option<String>,
    /// Password for SMTP auth
    #[serde(default)]
    pub password: Option<String>,
    /// Connection security
    #[serde(default = "default_security")]
    pub security: SmtpSecurity,
}

/// SMTP security mode
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SmtpSecurity {
    /// STARTTLS (recommended)
    StartTls,
    /// No TLS (dangerous, only for trusted networks)
    None,
}

struct WebhookBackend {
    client: Client,
    url: Url,
    method: Method,
    headers: HeaderMap,
    body: WebhookBody,
    message: Option<ValueSource>,
}

struct TelegramBackend {
    client: Client,
    bot_token: String,
    chat_id: String,
    api_base_url: Url,
    parse_mode: Option<String>,
    disable_web_page_preview: Option<bool>,
    message: Option<ValueSource>,
}

struct EmailBackend {
    mailer: AsyncSmtpTransport<Tokio1Executor>,
    from: Mailbox,
    to: Vec<Mailbox>,
    subject: Option<ValueSource>,
    message: Option<ValueSource>,
}

struct SilenceState {
    window: Duration,
    backend: SilenceBackend,
    key_template: Option<ValueSource>,
}

enum SilenceBackend {
    Memory(SilenceMemoryState),
    #[cfg(feature = "redis")]
    Redis(Box<SilenceRedisState>),
}

struct SilenceMemoryState {
    last_sent: Mutex<HashMap<String, Instant>>,
}

#[cfg(feature = "redis")]
struct SilenceRedisState {
    client: redis::Client,
    connection: Mutex<Option<ConnectionManager>>,
    key_prefix: String,
}

enum NotifyBackend {
    Webhook(WebhookBackend),
    Telegram(TelegramBackend),
    Email(EmailBackend),
}

/// Notify sink implementation
pub struct NotifySink {
    id: String,
    backend: NotifyBackend,
    silence: Option<SilenceState>,
}

impl NotifySink {
    /// Create a new notify sink
    pub fn new(
        id: impl Into<String>,
        config: NotifySinkConfig,
        system_notify: &crate::config::SystemNotifyConfig,
    ) -> Result<Self> {
        let (backend, silence) = match config {
            NotifySinkConfig::Webhook(cfg) => {
                let silence =
                    Self::build_silence(cfg.silence.clone(), system_notify.silence.as_ref())?;
                (NotifyBackend::Webhook(Self::build_webhook(cfg)?), silence)
            }
            NotifySinkConfig::Telegram(cfg) => {
                let silence =
                    Self::build_silence(cfg.silence.clone(), system_notify.silence.as_ref())?;
                (NotifyBackend::Telegram(Self::build_telegram(cfg)?), silence)
            }
            NotifySinkConfig::Email(cfg) => {
                let silence =
                    Self::build_silence(cfg.silence.clone(), system_notify.silence.as_ref())?;
                (NotifyBackend::Email(Self::build_email(cfg)?), silence)
            }
        };

        Ok(Self {
            id: id.into(),
            backend,
            silence,
        })
    }

    fn build_silence(
        config: Option<SilenceConfigDetail>,
        system: Option<&SystemNotifySilenceConfig>,
    ) -> Result<Option<SilenceState>> {
        let system_window = system.and_then(|s| s.window);
        let system_backend = system.and_then(|s| s.backend);
        let system_key = system.and_then(|s| s.key.clone());
        #[cfg(feature = "redis")]
        let system_redis = system.and_then(|s| s.redis.clone());
        #[cfg(not(feature = "redis"))]
        let _system_redis = system.and_then(|s| s.redis.clone());

        let (window, backend, key, redis) = match config {
            None => {
                if system.is_none() {
                    return Ok(None);
                }
                (system_window, None, None, None)
            }
            Some(detail) => (detail.window, detail.backend, detail.key, detail.redis),
        };
        #[cfg(not(feature = "redis"))]
        let _ = &redis;

        let window = window
            .or(system_window)
            .ok_or_else(|| Error::config("notify silence requires 'window' (sink or system)"))?;

        if window.is_zero() {
            return Err(Error::config(
                "notify silence window must be greater than zero",
            ));
        }

        let key_template = compile_template(key.or(system_key), "silence_key")?;

        let backend = backend
            .or(match system_backend {
                Some(SystemNotifySilenceBackend::Memory) => Some(SilenceBackendConfig::Memory),
                Some(SystemNotifySilenceBackend::Redis) => Some(SilenceBackendConfig::Redis),
                None => None,
            })
            .unwrap_or(SilenceBackendConfig::Memory);

        #[cfg(feature = "redis")]
        let redis = redis.or_else(|| {
            system_redis.map(|cfg| SilenceRedisConfig {
                url: cfg.url,
                key_prefix: cfg.key_prefix,
            })
        });

        let backend = match backend {
            SilenceBackendConfig::Memory => SilenceBackend::Memory(SilenceMemoryState {
                last_sent: Mutex::new(HashMap::new()),
            }),
            SilenceBackendConfig::Redis => {
                #[cfg(not(feature = "redis"))]
                {
                    return Err(Error::config(
                        "notify silence backend 'redis' requires feature 'redis'",
                    ));
                }
                #[cfg(feature = "redis")]
                {
                    let redis = redis.ok_or_else(|| {
                        Error::config("notify silence redis backend requires 'redis' config")
                    })?;
                    if redis.url.trim().is_empty() {
                        return Err(Error::config(
                            "notify silence redis backend requires non-empty 'redis.url'",
                        ));
                    }
                    let client = redis::Client::open(redis.url.clone()).map_err(|e| {
                        Error::config(format!("notify silence redis invalid 'redis.url': {}", e))
                    })?;
                    SilenceBackend::Redis(Box::new(SilenceRedisState {
                        client,
                        connection: Mutex::new(None),
                        key_prefix: redis.key_prefix,
                    }))
                }
            }
        };

        Ok(Some(SilenceState {
            window,
            backend,
            key_template,
        }))
    }

    async fn should_silence(&self, msg: &Message) -> Result<bool> {
        let Some(state) = &self.silence else {
            return Ok(false);
        };

        let key = resolve_silence_key(state.key_template.as_ref(), msg);
        let now = Instant::now();

        match &state.backend {
            SilenceBackend::Memory(memory) => {
                let mut last_sent = memory.last_sent.lock().await;

                if let Some(previous) = last_sent.get(&key)
                    && now.duration_since(*previous) < state.window
                {
                    return Ok(true);
                }

                last_sent.retain(|_, ts| now.duration_since(*ts) < state.window);
                last_sent.insert(key, now);
                Ok(false)
            }
            #[cfg(feature = "redis")]
            SilenceBackend::Redis(redis_state) => {
                let mut connection_guard = redis_state.connection.lock().await;
                if connection_guard.is_none() {
                    let connection = ConnectionManager::new(redis_state.client.clone())
                        .await
                        .map_err(|e| {
                            Error::sink(format!("notify silence redis connect failed: {}", e))
                        })?;
                    *connection_guard = Some(connection);
                }

                let connection = connection_guard
                    .as_mut()
                    .expect("connection manager must be initialized");

                let key = format!("{}{}", redis_state.key_prefix, key);
                let ttl_ms = state.window.as_millis().try_into().unwrap_or(i64::MAX);

                let set_result: redis::RedisResult<Option<String>> = redis::cmd("SET")
                    .arg(key)
                    .arg("1")
                    .arg("NX")
                    .arg("PX")
                    .arg(ttl_ms)
                    .query_async(connection)
                    .await;

                match set_result {
                    Ok(Some(_)) => Ok(false),
                    Ok(None) => Ok(true),
                    Err(err) => Err(Error::sink(format!(
                        "notify silence redis set failed: {}",
                        err
                    ))),
                }
            }
        }
    }

    fn build_webhook(cfg: WebhookNotifyConfig) -> Result<WebhookBackend> {
        if cfg.url.is_empty() {
            return Err(Error::config("notify webhook requires non-empty 'url'"));
        }

        let method = cfg.method.trim().to_uppercase();
        const SUPPORTED_METHODS: &[&str] = &["POST", "PUT", "PATCH"];
        if !SUPPORTED_METHODS.contains(&method.as_str()) {
            return Err(Error::config(format!(
                "notify webhook has unsupported 'method': {} (supported: POST, PUT, PATCH)",
                method
            )));
        }

        let url = Url::parse(&cfg.url)
            .map_err(|e| Error::config(format!("notify webhook has invalid 'url': {}", e)))?;
        let method = Method::from_bytes(method.as_bytes())
            .map_err(|e| Error::config(format!("notify webhook invalid method: {}", e)))?;

        let mut headers = HeaderMap::new();
        for (key, value) in &cfg.headers {
            let name = HeaderName::from_bytes(key.as_bytes()).map_err(|e| {
                Error::config(format!(
                    "notify webhook invalid header name '{}': {}",
                    key, e
                ))
            })?;
            let val = HeaderValue::from_str(value).map_err(|e| {
                Error::config(format!(
                    "notify webhook invalid header value for '{}': {}",
                    key, e
                ))
            })?;
            headers.insert(name, val);
        }

        let client = Client::builder().timeout(cfg.timeout).build()?;
        let message = compile_template(cfg.message, "webhook message")?;

        Ok(WebhookBackend {
            client,
            url,
            method,
            headers,
            body: cfg.body,
            message,
        })
    }

    fn build_telegram(cfg: TelegramNotifyConfig) -> Result<TelegramBackend> {
        if cfg.bot_token.trim().is_empty() {
            return Err(Error::config(
                "notify telegram requires non-empty 'bot_token'",
            ));
        }
        if cfg.chat_id.trim().is_empty() {
            return Err(Error::config(
                "notify telegram requires non-empty 'chat_id'",
            ));
        }

        if cfg.api_base_url.trim().is_empty() {
            return Err(Error::config(
                "notify telegram requires non-empty 'api_base_url'",
            ));
        }

        let mut base_url = cfg.api_base_url;
        if !base_url.ends_with('/') {
            base_url.push('/');
        }
        let api_base_url = Url::parse(&base_url).map_err(|e| {
            Error::config(format!("notify telegram has invalid 'api_base_url': {}", e))
        })?;

        let client = Client::builder().timeout(cfg.timeout).build()?;
        let message = compile_template(cfg.message, "telegram message")?;

        Ok(TelegramBackend {
            client,
            bot_token: cfg.bot_token.trim().to_string(),
            chat_id: cfg.chat_id.trim().to_string(),
            api_base_url,
            parse_mode: cfg.parse_mode,
            disable_web_page_preview: cfg.disable_web_page_preview,
            message,
        })
    }

    fn build_email(cfg: EmailNotifyConfig) -> Result<EmailBackend> {
        if cfg.smtp.server.trim().is_empty() {
            return Err(Error::config(
                "notify email requires non-empty 'smtp.server'",
            ));
        }
        if cfg.to.is_empty() {
            return Err(Error::config(
                "notify email requires at least one recipient in 'to'",
            ));
        }

        if cfg.smtp.username.is_some() != cfg.smtp.password.is_some() {
            return Err(Error::config(
                "notify email requires both 'smtp.username' and 'smtp.password' when using auth",
            ));
        }

        let mut builder = match cfg.smtp.security {
            SmtpSecurity::StartTls => AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(
                &cfg.smtp.server,
            )
            .map_err(|e| Error::config(format!("notify email invalid smtp server: {}", e)))?,
            SmtpSecurity::None => {
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&cfg.smtp.server)
            }
        };

        if let Some(port) = cfg.smtp.port {
            builder = builder.port(port);
        }

        if let (Some(username), Some(password)) = (cfg.smtp.username, cfg.smtp.password) {
            builder = builder.credentials(Credentials::new(username, password));
        }

        let mailer = builder.build();

        let from: Mailbox = cfg
            .from
            .parse()
            .map_err(|e| Error::config(format!("notify email invalid 'from' address: {}", e)))?;

        let mut to = Vec::with_capacity(cfg.to.len());
        for address in cfg.to {
            let mailbox: Mailbox = address.parse().map_err(|e| {
                Error::config(format!(
                    "notify email invalid recipient address '{}': {}",
                    address, e
                ))
            })?;
            to.push(mailbox);
        }

        let subject = compile_template(cfg.subject, "email subject")?;
        let message = compile_template(cfg.message, "email message")?;

        Ok(EmailBackend {
            mailer,
            from,
            to,
            subject,
            message,
        })
    }

    async fn send_webhook(&self, backend: &WebhookBackend, msg: &Message) -> Result<()> {
        let text = backend
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(msg, || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        let body = match backend.body {
            WebhookBody::Payload => msg.payload.clone(),
            WebhookBody::Full => serde_json::json!({
                "meta": msg.meta,
                "payload": msg.payload,
                "text": text,
            }),
        };

        let response = backend
            .client
            .request(backend.method.clone(), backend.url.clone())
            .headers(backend.headers.clone())
            .json(&body)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Error::sink(format!(
                "notify webhook request failed: {}",
                response.status()
            )));
        }

        Ok(())
    }

    async fn send_telegram(&self, backend: &TelegramBackend, msg: &Message) -> Result<()> {
        let text = backend
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(msg, || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        // Use format!("./bot{}/sendMessage") to force the path to be treated as relative,
        // preventing the tokenizer from interpreting "bot<id>:<token>" as a URL scheme.
        let url = backend
            .api_base_url
            .join(&format!("./bot{}/sendMessage", backend.bot_token))
            .map_err(|e| Error::sink(format!("notify telegram invalid api base url: {}", e)))?;
        let mut payload = serde_json::json!({
            "chat_id": backend.chat_id,
            "text": text,
        });

        if let Some(parse_mode) = backend.parse_mode.as_ref() {
            payload["parse_mode"] = Value::String(parse_mode.clone());
        }
        if let Some(disable) = backend.disable_web_page_preview {
            payload["disable_web_page_preview"] = Value::Bool(disable);
        }

        let response = backend.client.post(url).json(&payload).send().await?;
        if !response.status().is_success() {
            return Err(Error::sink(format!(
                "notify telegram request failed: {}",
                response.status()
            )));
        }

        Ok(())
    }

    async fn send_email(&self, backend: &EmailBackend, msg: &Message) -> Result<()> {
        let subject = backend
            .subject
            .as_ref()
            .map(|s| s.resolve_to_string(msg, || default_subject(msg)))
            .unwrap_or_else(|| default_subject(msg));
        let body = backend
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(msg, || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        let mut builder = EmailMessage::builder().from(backend.from.clone());
        for recipient in &backend.to {
            builder = builder.to(recipient.clone());
        }

        let email = builder
            .subject(subject)
            .body(body)
            .map_err(|e| Error::sink(format!("notify email build failed: {}", e)))?;

        backend
            .mailer
            .send(email)
            .await
            .map_err(|e| Error::sink(format!("notify email send failed: {}", e)))?;

        Ok(())
    }
}

#[async_trait]
impl Sink for NotifySink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        if self.should_silence(&msg).await? {
            return Ok(());
        }

        match &self.backend {
            NotifyBackend::Webhook(backend) => self.send_webhook(backend, &msg).await,
            NotifyBackend::Telegram(backend) => self.send_telegram(backend, &msg).await,
            NotifyBackend::Email(backend) => self.send_email(backend, &msg).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        SystemNotifyConfig, SystemNotifySilenceBackend, SystemNotifySilenceConfig,
    };
    use crate::message::Message;
    use serde_json::json;

    #[test]
    fn test_default_message_text_from_notify() {
        let notify = Notify::new("cpu_high", NotifySeverity::Warning, "CPU > 90%")
            .with_label("host", "api-1");
        let msg = Message::new("source", serde_json::to_value(notify).unwrap());

        let text = default_message_text(&msg);
        assert!(text.contains("cpu_high"));
        assert!(text.contains("CPU > 90%"));
        assert!(text.contains("labels"));
    }

    #[test]
    fn test_default_message_text_fallback() {
        let msg = Message::new("source", json!({"k": "v"}));
        let text = default_message_text(&msg);
        assert!(text.contains("\"k\":\"v\""));
    }

    #[test]
    fn test_default_silence_key_from_notify() {
        let notify =
            Notify::new("disk_full", NotifySeverity::Error, "disk 95%").with_label("host", "api-1");
        let msg = Message::new("source", serde_json::to_value(notify).unwrap());
        let key = default_silence_key(&msg);
        assert!(key.contains("disk_full"));
        assert!(key.contains("disk 95%"));
        assert!(key.contains("host=api-1"));
    }

    #[test]
    fn test_silence_inherits_system_defaults() {
        let system = SystemNotifyConfig {
            silence: Some(SystemNotifySilenceConfig {
                window: Some(Duration::from_secs(3600)),
                backend: Some(SystemNotifySilenceBackend::Memory),
                key: Some("{{ $.name }}".to_string()),
                redis: None,
            }),
        };

        let silence = NotifySink::build_silence(None, system.silence.as_ref())
            .unwrap()
            .unwrap();
        assert_eq!(silence.window, Duration::from_secs(3600));

        let msg = Message::new("source", json!({"name": "alert"}));
        let key = resolve_silence_key(silence.key_template.as_ref(), &msg);
        assert_eq!(key, "alert");
    }

    #[test]
    fn test_silence_override_key_uses_system_window() {
        let system = SystemNotifyConfig {
            silence: Some(SystemNotifySilenceConfig {
                window: Some(Duration::from_secs(1800)),
                backend: Some(SystemNotifySilenceBackend::Memory),
                key: Some("{{ $.name }}".to_string()),
                redis: None,
            }),
        };

        let silence = NotifySink::build_silence(
            Some(SilenceConfigDetail {
                window: None,
                backend: None,
                key: Some("{{ $.message }}".to_string()),
                redis: None,
            }),
            system.silence.as_ref(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(silence.window, Duration::from_secs(1800));

        let msg = Message::new("source", json!({"name": "n1", "message": "m1"}));
        let key = resolve_silence_key(silence.key_template.as_ref(), &msg);
        assert_eq!(key, "m1");
    }

    #[test]
    fn test_silence_requires_window_without_system_default() {
        let system = SystemNotifyConfig { silence: None };

        let err = NotifySink::build_silence(
            Some(SilenceConfigDetail {
                window: None,
                backend: None,
                key: Some("{{ $.message }}".to_string()),
                redis: None,
            }),
            system.silence.as_ref(),
        )
        .err()
        .unwrap();
        assert!(err.to_string().contains("notify silence requires 'window'"));
    }

    #[test]
    fn test_silence_redis_requires_config() {
        let system = SystemNotifyConfig {
            silence: Some(SystemNotifySilenceConfig {
                window: Some(Duration::from_secs(10)),
                backend: Some(SystemNotifySilenceBackend::Memory),
                key: None,
                redis: None,
            }),
        };

        let err = NotifySink::build_silence(
            Some(SilenceConfigDetail {
                window: None,
                backend: Some(SilenceBackendConfig::Redis),
                key: None,
                redis: None,
            }),
            system.silence.as_ref(),
        )
        .err()
        .unwrap();
        let message = err.to_string();
        if cfg!(feature = "redis") {
            assert!(message.contains("notify silence redis backend requires 'redis' config"));
        } else {
            assert!(message.contains("notify silence backend 'redis' requires feature 'redis'"));
        }
    }

    #[test]
    fn test_resolve_silence_key_template() {
        let notify = Notify::new("disk_full", NotifySeverity::Error, "disk 95%");
        let msg = Message::new("source", serde_json::to_value(notify).unwrap());
        let template = ValueSource::compile_optional(Some("{{ $.name }}"))
            .unwrap()
            .unwrap();
        let key = resolve_silence_key(Some(&template), &msg);
        assert_eq!(key, "disk_full");
    }

    #[test]
    fn test_telegram_url_construction() {
        let base_url = Url::parse("https://api.telegram.org").unwrap();
        // Bot token with a colon, which caused the issue
        let bot_token = "123456789:ABCDefGHIjkLmnOPQRstuVWxyz";

        let joined = base_url
            .join(&format!("./bot{}/sendMessage", bot_token))
            .unwrap();

        assert_eq!(
            joined.as_str(),
            "https://api.telegram.org/bot123456789:ABCDefGHIjkLmnOPQRstuVWxyz/sendMessage"
        );
    }
}
