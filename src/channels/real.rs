use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep_until, timeout};

use crate::domain::{ChannelKind, OutboxAction, OutboxItem, SIGNAL_DIRECT_PREFIX};

const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const TELEGRAM_GROUP_INTERVAL: Duration = Duration::from_millis(3100);
const TELEGRAM_RETRY_MARGIN: Duration = Duration::from_millis(100);
/// A Telegram send slower than this is logged, to show how often Telegram stalls.
const SLOW_TELEGRAM_SEND: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryReceipt {
    pub external_id: String,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ChannelDeliveryError {
    #[error("{0:?} destination is invalid")]
    InvalidDestination(ChannelKind),
    #[error("{0:?} delivery timed out")]
    Timeout(ChannelKind),
    #[error("{0:?} transport failed")]
    Transport(ChannelKind),
    #[error("{0:?} could not be reached")]
    Unreachable(ChannelKind),
    #[error("{kind:?} server failed: {detail}")]
    ServerError { kind: ChannelKind, detail: String },
    #[error("{kind:?} rate limited delivery for {retry_after_secs} seconds")]
    RateLimited {
        kind: ChannelKind,
        retry_after_secs: u64,
    },
    #[error("{kind:?} destination is unavailable: {detail}")]
    DestinationUnavailable { kind: ChannelKind, detail: String },
    #[error("{kind:?} rejected delivery: {detail}")]
    Rejected { kind: ChannelKind, detail: String },
    #[error("{0:?} returned a malformed or oversized response")]
    Malformed(ChannelKind),
    #[error("{0:?} is not configured")]
    NotConfigured(ChannelKind),
}

impl ChannelDeliveryError {
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Timeout(_)
                | Self::Transport(_)
                | Self::Unreachable(_)
                | Self::RateLimited { .. }
                | Self::Malformed(_)
                | Self::ServerError { .. }
        )
    }

    /// Whether the channel may have posted the message despite the error.
    /// Unreachable and rate-limited sends were never accepted.
    pub fn may_have_delivered(&self) -> bool {
        matches!(
            self,
            Self::Timeout(_) | Self::Transport(_) | Self::Malformed(_) | Self::ServerError { .. }
        )
    }
}

#[derive(Clone)]
pub struct TelegramClient {
    http: reqwest::Client,
    api_base: String,
    token: String,
    chat_id: i64,
    minimum_interval: Duration,
    next_send: Arc<Mutex<Instant>>,
}

impl TelegramClient {
    pub fn new(
        api_base: impl Into<String>,
        token: impl Into<String>,
        chat_id: i64,
        deadline: Duration,
    ) -> Result<Self, ChannelDeliveryError> {
        let api_base = api_base.into().trim_end_matches('/').to_owned();
        let minimum_interval = if api_base == "https://api.telegram.org" {
            TELEGRAM_GROUP_INTERVAL
        } else {
            Duration::ZERO
        };
        Ok(Self {
            http: http_client(deadline, ChannelKind::Telegram)?,
            api_base,
            token: token.into(),
            chat_id,
            minimum_interval,
            next_send: Arc::new(Mutex::new(Instant::now())),
        })
    }

    pub async fn send(&self, item: &OutboxItem) -> Result<DeliveryReceipt, ChannelDeliveryError> {
        if item.kind != ChannelKind::Telegram {
            return Err(ChannelDeliveryError::InvalidDestination(item.kind));
        }
        let target = self.target(&item.destination)?;
        let mut next_send = self.wait_for_send().await;
        let started = Instant::now();
        let result = if !item.attachments.is_empty() {
            telegram_send_attachments(&self.http, &self.api_base, &self.token, target, item).await
        } else {
            let mut payload = target.json();
            payload["text"] = json!(item.body);
            payload["link_preview_options"] = json!({"is_disabled": true});
            if !item.actions.is_empty() {
                payload["reply_markup"] = json!({
                    "inline_keyboard": item.actions.iter().map(|action| vec![json!({
                        "text": action.label,
                        "callback_data": action.id,
                    })]).collect::<Vec<_>>()
                });
            }
            telegram_send(&self.http, &self.api_base, &self.token, payload, item).await
        };
        let elapsed = started.elapsed();
        if elapsed > SLOW_TELEGRAM_SEND {
            tracing::warn!(
                elapsed_ms = elapsed.as_millis() as u64,
                destination = %item.destination,
                ok = result.is_ok(),
                "slow Telegram send"
            );
        }
        *next_send = Instant::now() + self.delay_after(result.as_ref().err());
        result
    }

    pub async fn create_forum_topic(&self, name: &str) -> Result<i64, ChannelDeliveryError> {
        let mut next_send = self.wait_for_send().await;
        let result = telegram_create_forum_topic(
            &self.http,
            &self.api_base,
            &self.token,
            self.chat_id,
            name,
        )
        .await;
        *next_send = Instant::now() + self.delay_after(result.as_ref().err());
        result
    }

    /// Shows the bot as typing in a topic or group for about five seconds. It
    /// is not paced like a post, so it never delays one.
    pub async fn send_typing(&self, destination: &str) -> Result<(), ChannelDeliveryError> {
        let kind = ChannelKind::Telegram;
        let mut body = self.target(destination)?.json();
        body["action"] = json!("typing");
        let response = self
            .http
            .post(format!(
                "{}/bot{}/sendChatAction",
                self.api_base, self.token
            ))
            .json(&body)
            .send()
            .await
            .map_err(|error| map_http_error(kind, &error))?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(ChannelDeliveryError::Rejected {
                kind,
                detail: format!(
                    "sendChatAction returned HTTP {}",
                    response.status().as_u16()
                ),
            })
        }
    }

    /// Replaces a posted message's text and buttons. Telegram refuses an edit
    /// that changes nothing, which counts as done.
    pub async fn edit_message(
        &self,
        message_id: i64,
        text: &str,
        actions: &[OutboxAction],
    ) -> Result<(), ChannelDeliveryError> {
        let kind = ChannelKind::Telegram;
        let keyboard = actions
            .iter()
            .map(|action| vec![json!({"text": action.label, "callback_data": action.id})])
            .collect::<Vec<_>>();
        let response = self
            .http
            .post(format!(
                "{}/bot{}/editMessageText",
                self.api_base, self.token
            ))
            .json(&json!({
                "chat_id": self.chat_id,
                "message_id": message_id,
                "text": text,
                "link_preview_options": {"is_disabled": true},
                "reply_markup": {"inline_keyboard": keyboard},
            }))
            .send()
            .await
            .map_err(|error| map_http_error(kind, &error))?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if status.is_success() || body.contains("message is not modified") {
            Ok(())
        } else {
            Err(ChannelDeliveryError::Rejected {
                kind,
                detail: format!("editMessageText returned HTTP {}", status.as_u16()),
            })
        }
    }

    /// Removes a posted message's buttons and keeps its text. Telegram
    /// refuses an edit that changes nothing, which counts as done.
    pub async fn remove_buttons(&self, message_id: i64) -> Result<(), ChannelDeliveryError> {
        let kind = ChannelKind::Telegram;
        let response = self
            .http
            .post(format!(
                "{}/bot{}/editMessageReplyMarkup",
                self.api_base, self.token
            ))
            .json(&json!({
                "chat_id": self.chat_id,
                "message_id": message_id,
                "reply_markup": {"inline_keyboard": []}
            }))
            .send()
            .await
            .map_err(|error| map_http_error(kind, &error))?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if status.is_success() || body.contains("message is not modified") {
            Ok(())
        } else {
            Err(ChannelDeliveryError::Rejected {
                kind,
                detail: format!("editMessageReplyMarkup returned HTTP {}", status.as_u16()),
            })
        }
    }

    /// The chat and topic a destination names: a topic of the owner's
    /// supergroup, or a group of its own.
    fn target(&self, destination: &str) -> Result<TelegramTarget, ChannelDeliveryError> {
        if let Some(chat_id) = crate::domain::telegram_chat_id(destination) {
            return Ok(TelegramTarget {
                chat_id,
                topic_id: None,
            });
        }
        let topic_id = destination
            .parse::<i64>()
            .map_err(|_| ChannelDeliveryError::InvalidDestination(ChannelKind::Telegram))?;
        Ok(TelegramTarget {
            chat_id: self.chat_id,
            topic_id: Some(topic_id),
        })
    }

    async fn wait_for_send(&self) -> tokio::sync::MutexGuard<'_, Instant> {
        let next_send = self.next_send.lock().await;
        if *next_send > Instant::now() {
            sleep_until(*next_send).await;
        }
        next_send
    }

    fn delay_after(&self, error: Option<&ChannelDeliveryError>) -> Duration {
        match error {
            Some(ChannelDeliveryError::RateLimited {
                retry_after_secs, ..
            }) => Duration::from_secs(*retry_after_secs)
                .saturating_add(TELEGRAM_RETRY_MARGIN)
                .max(self.minimum_interval),
            _ => self.minimum_interval,
        }
    }
}

/// How long a Signal send may take: signal-cli uploads a post's attachments
/// before it answers, so each megabyte of them adds two seconds to `base`. A
/// send that runs out of time may still post, and is retried, so too short a
/// deadline posts large attachments more than once.
fn signal_deadline(base: Duration, item: &OutboxItem) -> Duration {
    let bytes = item
        .attachments
        .iter()
        .map(|attachment| attachment.size)
        .sum::<u64>();
    base + Duration::from_secs(2 * bytes.div_ceil(1 << 20))
}

#[derive(Clone)]
pub struct SignalClient {
    socket: PathBuf,
    account: String,
    deadline: Duration,
}

impl SignalClient {
    pub fn new(socket: impl Into<PathBuf>, account: impl Into<String>, deadline: Duration) -> Self {
        Self {
            socket: socket.into(),
            account: account.into(),
            deadline,
        }
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub fn account(&self) -> &str {
        &self.account
    }

    pub async fn send(&self, item: &OutboxItem) -> Result<DeliveryReceipt, ChannelDeliveryError> {
        if item.kind != ChannelKind::Signal || item.destination.is_empty() {
            return Err(ChannelDeliveryError::InvalidDestination(item.kind));
        }
        timeout(signal_deadline(self.deadline, item), self.send_inner(item))
            .await
            .map_err(|_| ChannelDeliveryError::Timeout(ChannelKind::Signal))?
    }

    async fn send_inner(&self, item: &OutboxItem) -> Result<DeliveryReceipt, ChannelDeliveryError> {
        let mut stream = UnixStream::connect(&self.socket)
            .await
            .map_err(|_| ChannelDeliveryError::Unreachable(ChannelKind::Signal))?;
        let request_id = item.id.to_string();
        let mut params = json!({
            "message": item.body,
            "account": self.account,
        });
        match item.destination.strip_prefix(SIGNAL_DIRECT_PREFIX) {
            Some(recipient) => params["recipient"] = json!([recipient]),
            None => params["groupId"] = json!(item.destination),
        }
        if !item.attachments.is_empty() {
            params["attachments"] = Value::Array(
                item.attachments
                    .iter()
                    .map(|attachment| {
                        Value::String(format!(
                            "data:{};filename={};base64,{}",
                            attachment.media_type, attachment.file_name, attachment.data_base64
                        ))
                    })
                    .collect(),
            );
        }
        let request = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "send",
            "params": params,
        });
        let mut encoded = serde_json::to_vec(&request)
            .map_err(|_| ChannelDeliveryError::Malformed(ChannelKind::Signal))?;
        encoded.push(b'\n');
        stream
            .write_all(&encoded)
            .await
            .map_err(|_| ChannelDeliveryError::Transport(ChannelKind::Signal))?;
        stream
            .shutdown()
            .await
            .map_err(|_| ChannelDeliveryError::Transport(ChannelKind::Signal))?;

        let mut reader = BufReader::new(stream);
        loop {
            let mut line = Vec::new();
            let read = reader
                .read_until(b'\n', &mut line)
                .await
                .map_err(|_| ChannelDeliveryError::Transport(ChannelKind::Signal))?;
            if read == 0 {
                return Err(ChannelDeliveryError::Transport(ChannelKind::Signal));
            }
            if line.len() > MAX_RESPONSE_BYTES {
                return Err(ChannelDeliveryError::Malformed(ChannelKind::Signal));
            }
            let response: JsonRpcResponse = serde_json::from_slice(&line)
                .map_err(|_| ChannelDeliveryError::Malformed(ChannelKind::Signal))?;
            if response.id.as_deref() != Some(request_id.as_str()) {
                continue;
            }
            if let Some(error) = response.error {
                let detail = safe_remote_detail(&error.to_string());
                // signal-cli reports this when its connection to the Signal
                // server was already closed, so nothing was transmitted.
                return Err(if detail.contains("ChatServiceInactiveException") {
                    ChannelDeliveryError::Unreachable(ChannelKind::Signal)
                } else {
                    ChannelDeliveryError::Rejected {
                        kind: ChannelKind::Signal,
                        detail,
                    }
                });
            }
            let result = response
                .result
                .ok_or(ChannelDeliveryError::Malformed(ChannelKind::Signal))?;
            let external_id = result
                .get("timestamp")
                .and_then(Value::as_i64)
                .map(|value| value.to_string())
                .or_else(|| {
                    result
                        .get("timestamp")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .ok_or(ChannelDeliveryError::Malformed(ChannelKind::Signal))?;
            return Ok(DeliveryReceipt { external_id });
        }
    }
}

#[derive(Clone, Default)]
pub struct RealChannels {
    pub telegram: Option<TelegramClient>,
    pub telegram_by_harness: BTreeMap<String, TelegramClient>,
    pub signal: Option<SignalClient>,
    /// Further Signal accounts, each serving the routes bound to it.
    pub signal_extra: Vec<SignalClient>,
}

impl RealChannels {
    pub async fn send(&self, item: &OutboxItem) -> Result<DeliveryReceipt, ChannelDeliveryError> {
        self.send_as(item, None).await
    }

    /// The client for a Signal account, or the default one without a name.
    pub fn signal_client(&self, account: Option<&str>) -> Option<&SignalClient> {
        match account {
            None => self.signal.as_ref(),
            Some(account) => self
                .signal
                .iter()
                .chain(&self.signal_extra)
                .find(|client| client.account() == account),
        }
    }

    /// Sends an item, a Signal one through the named account.
    pub async fn send_as(
        &self,
        item: &OutboxItem,
        signal_account: Option<&str>,
    ) -> Result<DeliveryReceipt, ChannelDeliveryError> {
        match item.kind {
            ChannelKind::Telegram => {
                item.sender_harness
                    .as_ref()
                    .and_then(|harness| self.telegram_by_harness.get(&harness.to_ascii_lowercase()))
                    .or(self.telegram.as_ref())
                    .ok_or(ChannelDeliveryError::NotConfigured(item.kind))?
                    .send(item)
                    .await
            }
            ChannelKind::Signal => {
                self.signal_client(signal_account)
                    .ok_or(ChannelDeliveryError::NotConfigured(item.kind))?
                    .send(item)
                    .await
            }
        }
    }

    /// Shows the harness's bot, or the default bot, as typing in a topic.
    pub async fn telegram_typing(
        &self,
        harness: &str,
        destination: &str,
    ) -> Result<(), ChannelDeliveryError> {
        self.telegram_by_harness
            .get(&harness.to_ascii_lowercase())
            .or(self.telegram.as_ref())
            .ok_or(ChannelDeliveryError::NotConfigured(ChannelKind::Telegram))?
            .send_typing(destination)
            .await
    }

    /// Removes the buttons of a message the default bot posted.
    pub async fn remove_telegram_buttons(
        &self,
        message_id: i64,
    ) -> Result<(), ChannelDeliveryError> {
        self.telegram
            .as_ref()
            .ok_or(ChannelDeliveryError::NotConfigured(ChannelKind::Telegram))?
            .remove_buttons(message_id)
            .await
    }

    /// Replaces the text and buttons of a message the default bot posted.
    pub async fn edit_telegram_message(
        &self,
        message_id: i64,
        text: &str,
        actions: &[OutboxAction],
    ) -> Result<(), ChannelDeliveryError> {
        self.telegram
            .as_ref()
            .ok_or(ChannelDeliveryError::NotConfigured(ChannelKind::Telegram))?
            .edit_message(message_id, text, actions)
            .await
    }

    pub async fn create_telegram_topic(&self, name: &str) -> Result<i64, ChannelDeliveryError> {
        self.telegram
            .as_ref()
            .ok_or(ChannelDeliveryError::NotConfigured(ChannelKind::Telegram))?
            .create_forum_topic(name)
            .await
    }
}

#[derive(Deserialize)]
struct TelegramResponse {
    ok: bool,
    result: Option<Value>,
    description: Option<String>,
    error_code: Option<u16>,
    parameters: Option<TelegramParameters>,
}

#[derive(Deserialize)]
struct TelegramTopicResponse {
    ok: bool,
    result: Option<TelegramForumTopic>,
    description: Option<String>,
    error_code: Option<u16>,
    parameters: Option<TelegramParameters>,
}

#[derive(Deserialize)]
struct TelegramForumTopic {
    message_thread_id: i64,
}

#[derive(Deserialize)]
struct TelegramParameters {
    retry_after: Option<u64>,
}

#[derive(Deserialize)]
struct JsonRpcResponse {
    id: Option<String>,
    result: Option<Value>,
    error: Option<Value>,
}

async fn telegram_send(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    payload: Value,
    item: &OutboxItem,
) -> Result<DeliveryReceipt, ChannelDeliveryError> {
    let response = client
        .post(format!("{base}/bot{token}/sendMessage"))
        .header("x-panetone-delivery-id", item.id.to_string())
        .json(&payload)
        .send()
        .await
        .map_err(|error| map_http_error(item.kind, &error))?;
    telegram_response(response, item.kind).await
}

#[derive(Clone, Copy)]
struct TelegramTarget {
    chat_id: i64,
    topic_id: Option<i64>,
}

impl TelegramTarget {
    fn json(self) -> Value {
        let mut value = json!({"chat_id": self.chat_id});
        if let Some(topic_id) = self.topic_id {
            value["message_thread_id"] = json!(topic_id);
        }
        value
    }

    fn form(self) -> Form {
        let form = Form::new().text("chat_id", self.chat_id.to_string());
        match self.topic_id {
            Some(topic_id) => form.text("message_thread_id", topic_id.to_string()),
            None => form,
        }
    }
}

async fn telegram_send_attachments(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    target: TelegramTarget,
    item: &OutboxItem,
) -> Result<DeliveryReceipt, ChannelDeliveryError> {
    // Telegram groups photos and documents separately, so a post with both
    // goes as the photos, with the text as their caption, and then the
    // other files.
    let (photos, files): (Vec<_>, Vec<_>) =
        item.attachments.iter().cloned().partition(telegram_photo);
    if !photos.is_empty() && !files.is_empty() {
        let mut first = item.clone();
        first.attachments = photos;
        let receipt = Box::pin(telegram_send_attachments(
            client, base, token, target, &first,
        ))
        .await?;
        let mut rest = item.clone();
        rest.attachments = files;
        rest.body = String::new();
        Box::pin(telegram_send_attachments(
            client, base, token, target, &rest,
        ))
        .await?;
        return Ok(receipt);
    }
    if item.attachments.len() > 1 {
        return telegram_send_media_group(client, base, token, target, item).await;
    }
    let attachment = &item.attachments[0];
    let bytes = attachment
        .bytes()
        .map_err(|_| ChannelDeliveryError::Malformed(item.kind))?;
    let photo = telegram_photo(attachment);
    let field = if photo { "photo" } else { "document" };
    let method = if photo { "sendPhoto" } else { "sendDocument" };
    let part = Part::bytes(bytes)
        .file_name(attachment.file_name.clone())
        .mime_str(&attachment.media_type)
        .map_err(|_| ChannelDeliveryError::Malformed(item.kind))?;
    let mut form = target.form().part(field, part);
    if !item.body.is_empty() {
        form = form.text("caption", item.body.clone());
    }
    let response = client
        .post(format!("{base}/bot{token}/{method}"))
        .header("x-panetone-delivery-id", item.id.to_string())
        .multipart(form)
        .send()
        .await
        .map_err(|error| map_http_error(item.kind, &error))?;
    telegram_response(response, item.kind).await
}

async fn telegram_send_media_group(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    target: TelegramTarget,
    item: &OutboxItem,
) -> Result<DeliveryReceipt, ChannelDeliveryError> {
    let photos = item.attachments.iter().all(telegram_photo);
    let media_kind = if photos { "photo" } else { "document" };
    let media = item
        .attachments
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let mut entry = json!({
                "type": media_kind,
                "media": format!("attach://attachment_{index}"),
            });
            if index == 0 && !item.body.is_empty() {
                entry["caption"] = Value::String(item.body.clone());
            }
            entry
        })
        .collect::<Vec<_>>();
    let mut form = target.form().text(
        "media",
        serde_json::to_string(&media).map_err(|_| ChannelDeliveryError::Malformed(item.kind))?,
    );
    for (index, attachment) in item.attachments.iter().enumerate() {
        let bytes = attachment
            .bytes()
            .map_err(|_| ChannelDeliveryError::Malformed(item.kind))?;
        let part = Part::bytes(bytes)
            .file_name(attachment.file_name.clone())
            .mime_str(&attachment.media_type)
            .map_err(|_| ChannelDeliveryError::Malformed(item.kind))?;
        form = form.part(format!("attachment_{index}"), part);
    }
    let response = client
        .post(format!("{base}/bot{token}/sendMediaGroup"))
        .header("x-panetone-delivery-id", item.id.to_string())
        .multipart(form)
        .send()
        .await
        .map_err(|error| map_http_error(item.kind, &error))?;
    telegram_response(response, item.kind).await
}

/// Whether Telegram takes a file as a photo: an image whose width and height
/// add up to at most 10,000 pixels, neither more than 20 times the other. It
/// refuses the whole post over any other, so those go as documents.
fn telegram_photo(attachment: &crate::domain::ChannelAttachment) -> bool {
    matches!(
        attachment.media_type.as_str(),
        "image/jpeg" | "image/png" | "image/webp"
    ) && attachment
        .bytes()
        .ok()
        .and_then(|bytes| imagesize::blob_size(&bytes).ok())
        .is_some_and(|size| {
            let (short, long) = (size.width.min(size.height), size.width.max(size.height));
            short + long <= 10_000 && long <= 20 * short
        })
}

async fn telegram_response(
    response: reqwest::Response,
    kind: ChannelKind,
) -> Result<DeliveryReceipt, ChannelDeliveryError> {
    let status = response.status();
    let body = response_body(response, kind).await?;
    let parsed: TelegramResponse =
        serde_json::from_slice(&body).map_err(|_| ChannelDeliveryError::Malformed(kind))?;
    if status.is_success() && parsed.ok {
        return parsed
            .result
            .and_then(|result| telegram_message_id(&result))
            .map(|external_id| DeliveryReceipt { external_id })
            .ok_or(ChannelDeliveryError::Malformed(kind));
    }
    if status == StatusCode::TOO_MANY_REQUESTS || parsed.error_code == Some(429) {
        return Err(ChannelDeliveryError::RateLimited {
            kind,
            retry_after_secs: parsed
                .parameters
                .and_then(|parameters| parameters.retry_after)
                .unwrap_or(1),
        });
    }
    let detail = safe_remote_detail(
        parsed
            .description
            .as_deref()
            .unwrap_or("unknown Telegram error"),
    );
    if status.is_server_error() || parsed.error_code.is_some_and(|code| code >= 500) {
        return Err(ChannelDeliveryError::ServerError { kind, detail });
    }
    let lowered = detail.to_ascii_lowercase();
    if lowered.contains("message thread not found")
        || lowered.contains("chat not found")
        || lowered.contains("topic_closed")
    {
        Err(ChannelDeliveryError::DestinationUnavailable { kind, detail })
    } else {
        Err(ChannelDeliveryError::Rejected { kind, detail })
    }
}

fn telegram_message_id(result: &Value) -> Option<String> {
    result
        .get("message_id")
        .and_then(Value::as_i64)
        .or_else(|| {
            result
                .as_array()
                .and_then(|messages| messages.first())
                .and_then(|message| message.get("message_id"))
                .and_then(Value::as_i64)
        })
        .map(|message_id| message_id.to_string())
}

async fn telegram_create_forum_topic(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    chat_id: i64,
    name: &str,
) -> Result<i64, ChannelDeliveryError> {
    let kind = ChannelKind::Telegram;
    let response = client
        .post(format!("{base}/bot{token}/createForumTopic"))
        .json(&json!({"chat_id": chat_id, "name": name}))
        .send()
        .await
        .map_err(|error| map_http_error(kind, &error))?;
    let status = response.status();
    let body = response_body(response, kind).await?;
    let parsed: TelegramTopicResponse =
        serde_json::from_slice(&body).map_err(|_| ChannelDeliveryError::Malformed(kind))?;
    if status.is_success() && parsed.ok {
        return parsed
            .result
            .map(|topic| topic.message_thread_id)
            .filter(|topic_id| *topic_id > 0)
            .ok_or(ChannelDeliveryError::Malformed(kind));
    }
    if status == StatusCode::TOO_MANY_REQUESTS || parsed.error_code == Some(429) {
        return Err(ChannelDeliveryError::RateLimited {
            kind,
            retry_after_secs: parsed
                .parameters
                .and_then(|parameters| parameters.retry_after)
                .unwrap_or(1),
        });
    }
    Err(ChannelDeliveryError::Rejected {
        kind,
        detail: safe_remote_detail(
            parsed
                .description
                .as_deref()
                .unwrap_or("Telegram topic creation failed"),
        ),
    })
}

pub(super) fn http_client(
    deadline: Duration,
    kind: ChannelKind,
) -> Result<reqwest::Client, ChannelDeliveryError> {
    reqwest::Client::builder()
        .timeout(deadline)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .map_err(|_| ChannelDeliveryError::Transport(kind))
}

fn map_http_error(kind: ChannelKind, error: &reqwest::Error) -> ChannelDeliveryError {
    if error.is_timeout() {
        ChannelDeliveryError::Timeout(kind)
    } else if error.is_connect() {
        ChannelDeliveryError::Unreachable(kind)
    } else {
        ChannelDeliveryError::Transport(kind)
    }
}

pub(super) async fn response_body(
    mut response: reqwest::Response,
    kind: ChannelKind,
) -> Result<Vec<u8>, ChannelDeliveryError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(ChannelDeliveryError::Malformed(kind));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ChannelDeliveryError::Transport(kind))?
    {
        if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(ChannelDeliveryError::Malformed(kind));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn safe_remote_detail(detail: &str) -> String {
    detail
        .chars()
        .filter(|character| !character.is_control())
        .take(240)
        .collect::<String>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signal_send_gets_more_time_for_larger_attachments() {
        let item = |sizes: &[u64]| OutboxItem {
            id: crate::domain::EffectId::new(uuid::Uuid::from_u128(1)),
            route_id: None,
            sender_harness: None,
            source_agent: None,
            kind: ChannelKind::Signal,
            destination: "group".into(),
            body: "versions".into(),
            attachments: sizes
                .iter()
                .map(|size| crate::domain::ChannelAttachment {
                    file_name: "v.png".into(),
                    media_type: "image/png".into(),
                    size: *size,
                    sha256: String::new(),
                    data_base64: String::new(),
                })
                .collect(),
            actions: Vec::new(),
            state: crate::domain::OutboxState::Pending,
            attempts: 0,
            last_error: None,
            external_receipt: None,
            uncertain_attempts: 0,
            part: None,
            owner: None,
            turn_end: None,
        };
        let base = Duration::from_secs(10);
        assert_eq!(signal_deadline(base, &item(&[])), base);
        // Five images of about 5.6 MB, 28 MB in all, as one post that timed
        // out three times at 10 seconds.
        assert_eq!(
            signal_deadline(base, &item(&[5_599_315; 5])),
            Duration::from_secs(10 + 2 * 27)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn official_client_paces_group_messages_and_honors_retry_after() {
        let client = TelegramClient::new(
            "https://api.telegram.org",
            "test-token",
            -1001,
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(client.minimum_interval, TELEGRAM_GROUP_INTERVAL);

        {
            let mut next_send = client.next_send.lock().await;
            *next_send = Instant::now() + TELEGRAM_GROUP_INTERVAL;
        }
        let started = Instant::now();
        drop(client.wait_for_send().await);
        assert_eq!(Instant::now() - started, TELEGRAM_GROUP_INTERVAL);

        let error = ChannelDeliveryError::RateLimited {
            kind: ChannelKind::Telegram,
            retry_after_secs: 17,
        };
        let delay = client.delay_after(Some(&error));
        assert_eq!(delay, Duration::from_millis(17_100));
    }
}
