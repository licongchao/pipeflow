use async_trait::async_trait;
use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message as EmailMessage, Tokio1Executor};

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::value::ValueSource;

use super::provider::NotifyProvider;
use super::{
    EmailNotifyConfig, SmtpSecurity, compile_template, default_message_text, default_subject,
    message_for_template,
};

/// Email notification provider implementation
pub struct EmailProvider {
    mailer: AsyncSmtpTransport<Tokio1Executor>,
    from: Mailbox,
    to: Vec<Mailbox>,
    subject: Option<ValueSource>,
    message: Option<ValueSource>,
}

impl EmailProvider {
    /// Create a new EmailProvider
    pub fn new(cfg: EmailNotifyConfig) -> Result<Self> {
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

        Ok(Self {
            mailer,
            from,
            to,
            subject,
            message,
        })
    }
}

#[async_trait]
impl NotifyProvider for EmailProvider {
    async fn send(&self, msg: &Message) -> Result<()> {
        let render_msg = message_for_template(msg);
        let subject = self
            .subject
            .as_ref()
            .map(|s| s.resolve_to_string(render_msg.as_ref(), || default_subject(msg)))
            .unwrap_or_else(|| default_subject(msg));
        let body = self
            .message
            .as_ref()
            .map(|s| s.resolve_to_string(render_msg.as_ref(), || default_message_text(msg)))
            .unwrap_or_else(|| default_message_text(msg));

        let mut builder = EmailMessage::builder().from(self.from.clone());
        for recipient in &self.to {
            builder = builder.to(recipient.clone());
        }

        let email = builder
            .subject(subject)
            .body(body)
            .map_err(|e| Error::sink(format!("notify email build failed: {}", e)))?;

        self.mailer
            .send(email)
            .await
            .map_err(|e| Error::sink(format!("notify email send failed: {}", e)))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::notify::SmtpConfig;

    #[test]
    fn test_email_provider_config_validation() {
        // Test missing server
        let config = EmailNotifyConfig {
            smtp: SmtpConfig {
                server: "".to_string(),
                username: None,
                password: None,
                port: None,
                security: SmtpSecurity::None,
            },
            from: "from@example.com".to_string(),
            to: vec!["to@example.com".to_string()],
            subject: None,
            message: None,
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(EmailProvider::new(config).is_err());

        // Test missing recipients
        let config = EmailNotifyConfig {
            smtp: SmtpConfig {
                server: "smtp.example.com".to_string(),
                username: None,
                password: None,
                port: None,
                security: SmtpSecurity::None,
            },
            from: "from@example.com".to_string(),
            to: vec![],
            subject: None,
            message: None,
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(EmailProvider::new(config).is_err());

        // Test incomplete auth
        let config = EmailNotifyConfig {
            smtp: SmtpConfig {
                server: "smtp.example.com".to_string(),
                username: Some("user".to_string()),
                password: None,
                port: None,
                security: SmtpSecurity::None,
            },
            from: "from@example.com".to_string(),
            to: vec!["to@example.com".to_string()],
            subject: None,
            message: None,
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(EmailProvider::new(config).is_err());

        // Test invalid from address
        let config = EmailNotifyConfig {
            smtp: SmtpConfig {
                server: "smtp.example.com".to_string(),
                username: None,
                password: None,
                port: None,
                security: SmtpSecurity::None,
            },
            from: "invalid-email".to_string(),
            to: vec!["to@example.com".to_string()],
            subject: None,
            message: None,
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(EmailProvider::new(config).is_err());

        // Test valid config
        let config = EmailNotifyConfig {
            smtp: SmtpConfig {
                server: "smtp.example.com".to_string(),
                username: Some("user".to_string()),
                password: Some("pass".to_string()),
                port: Some(587),
                security: SmtpSecurity::None,
            },
            from: "from@example.com".to_string(),
            to: vec!["to@example.com".to_string()],
            subject: Some("Subject".to_string()),
            message: Some("Message".to_string()),
            min_severity: None,
            active_window: None,
            silence: None,
        };
        assert!(EmailProvider::new(config).is_ok());
    }
}
