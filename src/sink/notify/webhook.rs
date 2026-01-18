use async_trait::async_trait;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method, Url};

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::value::ValueSource;

use super::provider::NotifyProvider;
use super::{
    WebhookBody, WebhookNotifyConfig, compile_template, default_message_text, is_loopback_host,
    message_for_template,
};

pub(crate) struct WebhookProvider {
    client: Client,
    url: Url,
    method: Method,
    headers: HeaderMap,
    body: WebhookBody,
    message: Option<ValueSource>,
}

impl WebhookProvider {
    pub(crate) fn new(cfg: WebhookNotifyConfig) -> Result<Self> {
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

        let bypass_proxy = url.host_str().is_some_and(is_loopback_host);
        let mut builder = Client::builder().timeout(cfg.timeout);
        if cfg!(test) || bypass_proxy {
            builder = builder.no_proxy();
        }
        let client = builder.build()?;
        let message = compile_template(cfg.message, "webhook message")?;

        Ok(Self {
            client,
            url,
            method,
            headers,
            body: cfg.body,
            message,
        })
    }
}

#[async_trait]
impl NotifyProvider for WebhookProvider {
    async fn send(&self, msg: &Message) -> Result<()> {
        let render_msg = message_for_template(msg);
        let text = self
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(render_msg.as_ref(), || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        let body = match self.body {
            WebhookBody::Payload => msg.payload.clone(),
            WebhookBody::Full => serde_json::json!({
                "meta": msg.meta,
                "payload": msg.payload,
                "text": text,
            }),
        };

        let response = self
            .client
            .request(self.method.clone(), self.url.clone())
            .headers(self.headers.clone())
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
}
