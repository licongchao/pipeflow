use async_trait::async_trait;
use reqwest::{Client, Url};
use serde_json::Value;

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::value::ValueSource;

use super::provider::NotifyProvider;
use super::{
    TelegramNotifyConfig, compile_template, default_message_text, is_loopback_host,
    message_for_template,
};

pub(crate) struct TelegramProvider {
    client: Client,
    bot_token: String,
    chat_id: String,
    api_base_url: Url,
    parse_mode: Option<String>,
    disable_web_page_preview: Option<bool>,
    message: Option<ValueSource>,
}

impl TelegramProvider {
    pub(crate) fn new(cfg: TelegramNotifyConfig) -> Result<Self> {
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

        let bypass_proxy = api_base_url.host_str().is_some_and(is_loopback_host);
        let mut builder = Client::builder().timeout(cfg.timeout);
        if cfg!(test) || bypass_proxy {
            builder = builder.no_proxy();
        }
        let client = builder.build()?;
        let message = compile_template(cfg.message, "telegram message")?;

        Ok(Self {
            client,
            bot_token: cfg.bot_token.trim().to_string(),
            chat_id: cfg.chat_id.trim().to_string(),
            api_base_url,
            parse_mode: cfg.parse_mode,
            disable_web_page_preview: cfg.disable_web_page_preview,
            message,
        })
    }
}

#[async_trait]
impl NotifyProvider for TelegramProvider {
    async fn send(&self, msg: &Message) -> Result<()> {
        let render_msg = message_for_template(msg);
        let text = self
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(render_msg.as_ref(), || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        // Use format!("./bot{}/sendMessage") to force the path to be treated as relative,
        // preventing the tokenizer from interpreting "bot<id>:<token>" as a URL scheme.
        let url = self
            .api_base_url
            .join(&format!("./bot{}/sendMessage", self.bot_token))
            .map_err(|e| Error::sink(format!("notify telegram invalid api base url: {}", e)))?;
        let mut payload = serde_json::json!({
            "chat_id": self.chat_id,
            "text": text,
        });

        if let Some(parse_mode) = self.parse_mode.as_ref() {
            payload["parse_mode"] = Value::String(parse_mode.clone());
        }
        if let Some(disable) = self.disable_web_page_preview {
            payload["disable_web_page_preview"] = Value::Bool(disable);
        }

        let response = self.client.post(url).json(&payload).send().await?;
        if !response.status().is_success() {
            return Err(Error::sink(format!(
                "notify telegram request failed: {}",
                response.status()
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_telegram_provider_config_validation() {
        // Test missing bot token
        let config = TelegramNotifyConfig {
            bot_token: "".to_string(),
            chat_id: "123".to_string(),
            api_base_url: "https://api.telegram.org".to_string(),
            parse_mode: None,
            disable_web_page_preview: None,
            message: None,
            timeout: Duration::from_secs(10),
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(TelegramProvider::new(config).is_err());

        // Test missing chat_id
        let config = TelegramNotifyConfig {
            bot_token: "token".to_string(),
            chat_id: "".to_string(),
            api_base_url: "https://api.telegram.org".to_string(),
            parse_mode: None,
            disable_web_page_preview: None,
            message: None,
            timeout: Duration::from_secs(10),
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(TelegramProvider::new(config).is_err());

        // Test missing api_base_url
        let config = TelegramNotifyConfig {
            bot_token: "token".to_string(),
            chat_id: "123".to_string(),
            api_base_url: "".to_string(),
            parse_mode: None,
            disable_web_page_preview: None,
            message: None,
            timeout: Duration::from_secs(10),
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(TelegramProvider::new(config).is_err());

        // Test valid config
        let config = TelegramNotifyConfig {
            bot_token: "token".to_string(),
            chat_id: "123".to_string(),
            api_base_url: "https://api.telegram.org".to_string(),
            parse_mode: Some("Markdown".to_string()),
            disable_web_page_preview: Some(true),
            message: Some("test message".to_string()),
            timeout: Duration::from_secs(10),
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(TelegramProvider::new(config).is_ok());
    }
}
