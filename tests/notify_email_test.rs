use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::time::timeout;

use pipeflow::common::message::Message;
use pipeflow::sink::notify::email::EmailProvider;
use pipeflow::sink::notify::provider::NotifyProvider;
use pipeflow::sink::notify::{EmailNotifyConfig, SmtpConfig, SmtpSecurity};

/// A simple Mock SMTP Server that records received commands
struct MockSmtpServer {
    addr: SocketAddr,
    received_commands: Arc<Mutex<Vec<String>>>,
    shutdown_tx: tokio::sync::broadcast::Sender<()>,
}

impl MockSmtpServer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received_commands = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, _) = tokio::sync::broadcast::channel(1);

        let received_clone = received_commands.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    Ok((mut socket, _)) = listener.accept() => {
                        let received = received_clone.clone();
                        tokio::spawn(async move {
                            // Initial greeting
                            if socket.write_all(b"220 localhost ESMTP Mock\r\n").await.is_err() {
                                return;
                            }

                            let mut buf = [0u8; 1024];
                            loop {
                                match socket.read(&mut buf).await {
                                    Ok(0) => break,
                                    Ok(n) => {
                                        let data = String::from_utf8_lossy(&buf[..n]);
                                        for line in data.lines() {
                                            let line = line.trim();
                                            if line.is_empty() { continue; }

                                            {
                                                let mut cmds = received.lock().await;
                                                cmds.push(line.to_string());
                                            }

                                            let response = if line.starts_with("EHLO") || line.starts_with("HELO") {
                                                b"250-localhost\r\n250 AUTH PLAIN LOGIN\r\n".as_slice()
                                            } else if line.starts_with("AUTH PLAIN") {
                                                b"235 2.7.0 Authentication successful\r\n".as_slice()
                                            } else if line.starts_with("MAIL FROM") {
                                                b"250 2.1.0 Ok\r\n".as_slice()
                                            } else if line.starts_with("RCPT TO") {
                                                b"250 2.1.5 Ok\r\n".as_slice()
                                            } else if line.starts_with("DATA") {
                                                b"354 End data with <CR><LF>.<CR><LF>\r\n".as_slice()
                                            } else if line == "." {
                                                b"250 2.0.0 Ok: queued\r\n".as_slice()
                                            } else if line == "QUIT" {
                                                b"221 2.0.0 Bye\r\n".as_slice()
                                            } else {
                                                // Assume it's data content or unknown
                                                continue;
                                            };

                                            if socket.write_all(response).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                        });
                    }
                    _ = shutdown_rx.recv() => {
                        break;
                    }
                }
            }
        });

        Self {
            addr,
            received_commands,
            shutdown_tx,
        }
    }

    async fn get_commands(&self) -> Vec<String> {
        self.received_commands.lock().await.clone()
    }
}

impl Drop for MockSmtpServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(());
    }
}

#[tokio::test]
async fn test_email_send_success() {
    let server = MockSmtpServer::start().await;

    let config = EmailNotifyConfig {
        smtp: SmtpConfig {
            server: "127.0.0.1".to_string(),
            port: Some(server.addr.port()),
            username: Some("user".to_string()),
            password: Some("pass".to_string()),
            security: SmtpSecurity::None,
        },
        from: "sender@example.com".to_string(),
        to: vec!["recipient@example.com".to_string()],
        subject: Some("Alert: {{ title }}".to_string()),
        message: Some("Body: {{ body }}".to_string()),
        min_severity: None,
        active_window: None,
        silence: None,
    };

    let provider = EmailProvider::new(config).expect("Failed to create provider");

    let payload = json!({
        "title": "High Load",
        "body": "CPU usage at 90%"
    });
    let msg = Message::new("test", payload);

    let send_fut = provider.send(&msg);
    let result = timeout(Duration::from_secs(5), send_fut)
        .await
        .expect("Timeout");

    assert!(result.is_ok(), "Email send failed: {:?}", result.err());

    let commands = server.get_commands().await;

    // Verify sequence of commands
    assert!(
        commands
            .iter()
            .any(|c| c.contains("EHLO") || c.contains("HELO"))
    );
    // Auth might be base64 encoded, just check for AUTH
    assert!(commands.iter().any(|c| c.contains("AUTH")));
    assert!(
        commands
            .iter()
            .any(|c| c.contains("MAIL FROM:<sender@example.com>"))
    );
    assert!(
        commands
            .iter()
            .any(|c| c.contains("RCPT TO:<recipient@example.com>"))
    );
    assert!(commands.iter().any(|c| c == "DATA"));
    assert!(
        commands
            .iter()
            .any(|c| c.contains("Subject: Alert: High Load"))
    );
    assert!(
        commands
            .iter()
            .any(|c| c.contains("Body: CPU usage at 90%"))
    );
    assert!(commands.iter().any(|c| c == "."));
    assert!(commands.iter().any(|c| c == "QUIT"));
}

#[tokio::test]
async fn test_email_validation_errors() {
    // Empty server
    let cfg = EmailNotifyConfig {
        smtp: SmtpConfig {
            server: "".to_string(),
            port: None,
            username: None,
            password: None,
            security: SmtpSecurity::None,
        },
        from: "a@b.com".to_string(),
        to: vec!["c@d.com".to_string()],
        subject: None,
        message: None,
        min_severity: None,
        active_window: None,
        silence: None,
    };
    assert!(EmailProvider::new(cfg).is_err());

    // Missing password with username
    let cfg = EmailNotifyConfig {
        smtp: SmtpConfig {
            server: "localhost".to_string(),
            port: None,
            username: Some("user".to_string()),
            password: None,
            security: SmtpSecurity::None,
        },
        from: "a@b.com".to_string(),
        to: vec!["c@d.com".to_string()],
        subject: None,
        message: None,
        min_severity: None,
        active_window: None,
        silence: None,
    };
    assert!(EmailProvider::new(cfg).is_err());
}
