use std::time::Duration;

use base64::Engine;
use panetone::channels::{ChannelDeliveryError, RealChannels, SignalClient, TelegramClient};
use panetone::domain::{
    ChannelAttachment, ChannelKind, EffectId, OutboxAction, OutboxItem, OutboxState,
};
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Debug)]
struct CapturedHttp {
    request_line: String,
    headers: String,
    body: Value,
}

#[derive(Debug)]
struct CapturedRawHttp {
    request_line: String,
    headers: String,
    body: Vec<u8>,
}

async fn http_server(
    response: &'static [u8],
    delay: Duration,
) -> (String, JoinHandle<CapturedHttp>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut received = Vec::new();
        let header_end = loop {
            let mut chunk = [0_u8; 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "client closed before completing HTTP headers");
            received.extend_from_slice(&chunk[..read]);
            if let Some(position) = received.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break position + 4;
            }
        };
        let header = String::from_utf8(received[..header_end].to_vec()).unwrap();
        let content_length = header
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length: ")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        while received.len() - header_end < content_length {
            let mut chunk = [0_u8; 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "client closed before completing HTTP body");
            received.extend_from_slice(&chunk[..read]);
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        stream.write_all(response).await.unwrap();
        let request_line = header.lines().next().unwrap().to_owned();
        let body =
            serde_json::from_slice(&received[header_end..header_end + content_length]).unwrap();
        CapturedHttp {
            request_line,
            headers: header,
            body,
        }
    });
    (format!("http://{address}"), task)
}

async fn raw_http_server(response: &'static [u8]) -> (String, JoinHandle<CapturedRawHttp>) {
    let (base, task) = raw_http_server_answering(vec![response]).await;
    (
        base,
        tokio::spawn(async move { task.await.unwrap().remove(0) }),
    )
}

/// A server that answers one request with each response in turn, each on
/// its own connection.
async fn raw_http_server_answering(
    responses: Vec<&'static [u8]>,
) -> (String, JoinHandle<Vec<CapturedRawHttp>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut captured = Vec::new();
        for response in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut received = Vec::new();
            let header_end = loop {
                let mut chunk = [0_u8; 1024];
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0);
                received.extend_from_slice(&chunk[..read]);
                if let Some(position) = received.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    break position + 4;
                }
            };
            let headers = String::from_utf8(received[..header_end].to_vec()).unwrap();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length: ")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap();
            while received.len() - header_end < content_length {
                let mut chunk = [0_u8; 1024];
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0);
                received.extend_from_slice(&chunk[..read]);
            }
            stream.write_all(response).await.unwrap();
            captured.push(CapturedRawHttp {
                request_line: headers.lines().next().unwrap().to_owned(),
                headers,
                body: received[header_end..header_end + content_length].to_vec(),
            });
        }
        captured
    });
    (format!("http://{address}"), task)
}

/// The start of a PNG of this size, followed by `text`, in Base64.
fn png(width: u32, height: u32, text: &str) -> String {
    let mut bytes = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
    bytes.extend(width.to_be_bytes());
    bytes.extend(height.to_be_bytes());
    bytes.extend(text.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn item(kind: ChannelKind, destination: &str) -> OutboxItem {
    OutboxItem {
        id: EffectId::new(Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap()),
        route_id: None,
        sender_harness: None,
        source_agent: None,
        kind,
        destination: destination.into(),
        body: "message café ✓".into(),
        attachments: Vec::new(),
        actions: Vec::new(),
        state: OutboxState::Delivering,
        attempts: 1,
        last_error: None,
        external_receipt: None,
        uncertain_attempts: 0,
        part: None,
        owner: None,
        turn_end: None,
    }
}

#[tokio::test]
async fn telegram_sends_the_expected_stable_request() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 39\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":401}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    let receipt = telegram
        .send(&item(ChannelKind::Telegram, "77"))
        .await
        .unwrap();
    assert_eq!(receipt.external_id, "401");
    let request = request.await.unwrap();
    assert_eq!(
        request.request_line,
        "POST /botfake-token/sendMessage HTTP/1.1"
    );
    assert_eq!(request.body["chat_id"], -1001);
    assert_eq!(request.body["message_thread_id"], 77);
    assert_eq!(request.body["text"], "message café ✓");
    assert!(request.headers.contains("x-panetone-delivery-id: 11111111"));
}

#[tokio::test]
async fn telegram_sends_to_a_group_of_its_own_without_a_topic() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 39\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":403}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    telegram
        .send(&item(ChannelKind::Telegram, "chat:-2001"))
        .await
        .unwrap();
    let request = request.await.unwrap();
    assert_eq!(request.body["chat_id"], -2001);
    assert!(request.body.get("message_thread_id").is_none());
}

#[tokio::test]
async fn telegram_sends_approval_choices_as_inline_buttons() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 39\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":402}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    let mut message = item(ChannelKind::Telegram, "77");
    message.actions = vec![
        OutboxAction {
            id: "wakap:0123456789abcdef01234567:allow_once".into(),
            label: "Allow once".into(),
        },
        OutboxAction {
            id: "wakap:0123456789abcdef01234567:reject".into(),
            label: "Reject".into(),
        },
    ];
    telegram.send(&message).await.unwrap();
    let request = request.await.unwrap();
    assert_eq!(
        request.body["reply_markup"]["inline_keyboard"][0][0]["text"],
        "Allow once"
    );
    assert_eq!(
        request.body["reply_markup"]["inline_keyboard"][1][0]["callback_data"],
        "wakap:0123456789abcdef01234567:reject"
    );
}

#[tokio::test]
async fn telegram_sends_an_image_attachment_as_multipart_photo() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 39\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":403}}";
    let (base, request) = raw_http_server(response).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    let mut message = item(ChannelKind::Telegram, "77");
    message.body = "scene caption".into();
    message.attachments.push(ChannelAttachment {
        file_name: "scene.png".into(),
        media_type: "image/png".into(),
        size: 33,
        sha256: "unused-by-adapter".into(),
        data_base64: png(800, 600, "png bytes"),
    });

    let receipt = telegram.send(&message).await.unwrap();
    assert_eq!(receipt.external_id, "403");
    let request = request.await.unwrap();
    assert_eq!(
        request.request_line,
        "POST /botfake-token/sendPhoto HTTP/1.1"
    );
    assert!(request.headers.contains("multipart/form-data"));
    let body = String::from_utf8_lossy(&request.body);
    assert!(body.contains("name=\"photo\"; filename=\"scene.png\""));
    assert!(body.contains("Content-Type: image/png"));
    assert!(body.contains("png bytes"));
    assert!(body.contains("scene caption"));
    assert!(body.contains("-1001"));
    assert!(body.contains("77"));
}

#[tokio::test]
async fn telegram_sends_multiple_images_as_one_media_group() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"ok\":true,\"result\":[{\"message_id\":404},{\"message_id\":405}]}";
    let (base, request) = raw_http_server(response).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    let mut message = item(ChannelKind::Telegram, "77");
    message.body = "two scenes".into();
    message.attachments = vec![
        ChannelAttachment {
            file_name: "first.png".into(),
            media_type: "image/png".into(),
            size: 5,
            sha256: "unused".into(),
            data_base64: png(800, 600, "first"),
        },
        ChannelAttachment {
            file_name: "second.jpg".into(),
            media_type: "image/jpeg".into(),
            size: 6,
            sha256: "unused".into(),
            data_base64: png(800, 600, "second"),
        },
    ];

    let receipt = telegram.send(&message).await.unwrap();
    assert_eq!(receipt.external_id, "404");
    let request = request.await.unwrap();
    assert_eq!(
        request.request_line,
        "POST /botfake-token/sendMediaGroup HTTP/1.1"
    );
    let body = String::from_utf8_lossy(&request.body);
    assert!(body.contains("attach://attachment_0"));
    assert!(body.contains("attach://attachment_1"));
    assert!(body.contains("filename=\"first.png\""));
    assert!(body.contains("filename=\"second.jpg\""));
    assert!(body.contains("two scenes"));
    assert!(body.contains("first"));
    assert!(body.contains("second"));
}

#[tokio::test]
async fn telegram_sends_photos_and_other_files_of_one_post_as_two_groups() {
    let photos = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":406}}";
    let others = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"ok\":true,\"result\":[{\"message_id\":407},{\"message_id\":408}]}";
    let (base, requests) = raw_http_server_answering(vec![photos, others]).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    let mut message = item(ChannelKind::Telegram, "77");
    message.body = "all four characters".into();
    let attachment = |name: &str, media_type: &str| ChannelAttachment {
        file_name: name.into(),
        media_type: media_type.into(),
        size: 5,
        sha256: "unused".into(),
        data_base64: png(800, 600, "first"),
    };
    message.attachments = vec![
        attachment("all-rows.png", "image/png"),
        attachment("tomato-thinking.gif", "image/gif"),
        attachment("girl-thinking.gif", "image/gif"),
    ];

    let receipt = telegram.send(&message).await.unwrap();
    assert_eq!(receipt.external_id, "406");
    let requests = requests.await.unwrap();
    // The photo with the text as its caption, then the other files.
    assert_eq!(
        requests[0].request_line,
        "POST /botfake-token/sendPhoto HTTP/1.1"
    );
    let first = String::from_utf8_lossy(&requests[0].body);
    assert!(first.contains("filename=\"all-rows.png\"") && first.contains("all four characters"));
    assert_eq!(
        requests[1].request_line,
        "POST /botfake-token/sendMediaGroup HTTP/1.1"
    );
    let second = String::from_utf8_lossy(&requests[1].body);
    assert!(
        second.contains("filename=\"tomato-thinking.gif\"")
            && second.contains("filename=\"girl-thinking.gif\"")
    );
    assert!(!second.contains("all four characters"));
}

#[tokio::test]
async fn telegram_gets_an_image_it_refuses_as_a_photo_as_a_document() {
    // Too many pixels in all, too narrow, and not readable as an image.
    for data in [
        png(1075, 16018, ""),
        png(100, 2001, ""),
        "cG5nIGJ5dGVz".into(),
    ] {
        let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"ok\":true,\"result\":[{\"message_id\":409},{\"message_id\":410}]}";
        let (base, request) = raw_http_server(response).await;
        let telegram =
            TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
        let mut message = item(ChannelKind::Telegram, "77");
        message.body = "the review".into();
        let attachment = |name: &str, media_type: &str, data: &str| ChannelAttachment {
            file_name: name.into(),
            media_type: media_type.into(),
            size: 5,
            sha256: "unused".into(),
            data_base64: data.into(),
        };
        message.attachments = vec![
            attachment("review.md", "text/markdown", "Zmlyc3Q="),
            attachment("review.png", "image/png", &data),
        ];
        telegram.send(&message).await.unwrap();
        let request = request.await.unwrap();
        assert_eq!(
            request.request_line,
            "POST /botfake-token/sendMediaGroup HTTP/1.1"
        );
        let body = String::from_utf8_lossy(&request.body);
        assert!(body.contains("\"type\":\"document\"") && !body.contains("\"type\":\"photo\""));
        assert!(body.contains("filename=\"review.md\"") && body.contains("the review"));
        assert!(body.contains("filename=\"review.png\""));
    }
}

#[tokio::test]
async fn telegram_creates_a_forum_topic_for_a_new_route() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 85\r\n\r\n{\"ok\":true,\"result\":{\"message_thread_id\":777,\"name\":\"infobase\",\"icon_color\":7322096}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let telegram = TelegramClient::new(&base, "fake-token", -1001, Duration::from_secs(2)).unwrap();
    assert_eq!(telegram.create_forum_topic("infobase").await.unwrap(), 777);
    let request = request.await.unwrap();
    assert_eq!(
        request.request_line,
        "POST /botfake-token/createForumTopic HTTP/1.1"
    );
    assert_eq!(request.body["chat_id"], -1001);
    assert_eq!(request.body["name"], "infobase");
}

#[tokio::test]
async fn telegram_shows_the_harness_bot_typing_in_a_topic() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 25\r\n\r\n{\"ok\":true,\"result\":true}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let mut channels = RealChannels::default();
    channels.telegram_by_harness.insert(
        "claude".into(),
        TelegramClient::new(&base, "claude-token", -1001, Duration::from_secs(2)).unwrap(),
    );
    channels.telegram_typing("Claude", "77").await.unwrap();
    let request = request.await.unwrap();
    assert_eq!(
        request.request_line,
        "POST /botclaude-token/sendChatAction HTTP/1.1"
    );
    assert_eq!(
        request.body,
        serde_json::json!({"chat_id": -1001, "message_thread_id": 77, "action": "typing"})
    );
    assert!(matches!(
        RealChannels::default()
            .telegram_typing("claude", "77")
            .await,
        Err(ChannelDeliveryError::NotConfigured(ChannelKind::Telegram))
    ));
}

#[tokio::test]
async fn telegram_uses_the_originating_harness_bot_when_configured() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 39\r\n\r\n{\"ok\":true,\"result\":{\"message_id\":402}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let telegram =
        TelegramClient::new(&base, "codex-token", -1001, Duration::from_secs(2)).unwrap();
    let mut channels = RealChannels::default();
    channels
        .telegram_by_harness
        .insert("codex".into(), telegram);
    let mut message = item(ChannelKind::Telegram, "77");
    message.sender_harness = Some("CoDeX".into());

    let receipt = channels.send(&message).await.unwrap();
    assert_eq!(receipt.external_id, "402");
    assert_eq!(
        request.await.unwrap().request_line,
        "POST /botcodex-token/sendMessage HTTP/1.1"
    );
}

#[tokio::test]
async fn http_channels_classify_rate_limits_malformed_timeouts_and_disconnects() {
    let response = b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: 83\r\n\r\n{\"ok\":false,\"error_code\":429,\"description\":\"retry\",\"parameters\":{\"retry_after\":17}}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    assert!(matches!(
        client.send(&item(ChannelKind::Telegram, "1")).await,
        Err(ChannelDeliveryError::RateLimited {
            retry_after_secs: 17,
            ..
        })
    ));
    request.await.unwrap();

    let response = b"HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 83\r\n\r\n{\"ok\":false,\"error_code\":400,\"description\":\"Bad Request: message thread not found\"}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    assert!(matches!(
        client.send(&item(ChannelKind::Telegram, "1")).await,
        Err(ChannelDeliveryError::DestinationUnavailable {
            kind: ChannelKind::Telegram,
            ..
        })
    ));
    request.await.unwrap();

    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nnope";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    assert!(matches!(
        client.send(&item(ChannelKind::Telegram, "1")).await,
        Err(ChannelDeliveryError::Malformed(ChannelKind::Telegram))
    ));
    request.await.unwrap();

    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    let error = client
        .send(&item(ChannelKind::Telegram, "1"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ChannelDeliveryError::Transport(ChannelKind::Telegram)
    );
    assert!(error.retryable());
    request.await.unwrap();

    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
    let (base, request) = http_server(response, Duration::from_millis(200)).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_millis(20)).unwrap();
    let error = client
        .send(&item(ChannelKind::Telegram, "1"))
        .await
        .unwrap_err();
    assert_eq!(error, ChannelDeliveryError::Timeout(ChannelKind::Telegram));
    assert!(!error.to_string().contains("secret"));
    let _ = request.await;
}

#[tokio::test]
async fn channel_errors_say_whether_the_message_may_have_been_posted() {
    let response = b"HTTP/1.1 502 Bad Gateway\r\nContent-Type: application/json\r\nContent-Length: 57\r\n\r\n{\"ok\":false,\"error_code\":502,\"description\":\"Bad Gateway\"}";
    let (base, request) = http_server(response, Duration::ZERO).await;
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    let error = client
        .send(&item(ChannelKind::Telegram, "1"))
        .await
        .unwrap_err();
    assert!(matches!(error, ChannelDeliveryError::ServerError { .. }));
    assert!(error.retryable() && error.may_have_delivered());
    request.await.unwrap();

    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let client = TelegramClient::new(&base, "secret", -1, Duration::from_secs(2)).unwrap();
    let error = client
        .send(&item(ChannelKind::Telegram, "1"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ChannelDeliveryError::Unreachable(ChannelKind::Telegram)
    );
    assert!(error.retryable() && !error.may_have_delivered());

    let rate_limited = ChannelDeliveryError::RateLimited {
        kind: ChannelKind::Telegram,
        retry_after_secs: 1,
    };
    assert!(!rate_limited.may_have_delivered());
    assert!(ChannelDeliveryError::Timeout(ChannelKind::Telegram).may_have_delivered());

    let directory = tempdir().unwrap();
    let signal = SignalClient::new(
        directory.path().join("missing.sock"),
        "+15550000",
        Duration::from_secs(2),
    );
    let error = signal
        .send(&item(ChannelKind::Signal, "group-one"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ChannelDeliveryError::Unreachable(ChannelKind::Signal)
    );
    assert!(!error.may_have_delivered());

    let socket = directory.path().join("inactive.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        stream.read_to_end(&mut request).await.unwrap();
        stream
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"error\":{\"code\":-32603,\"message\":\"Failed to send message: the connection was closed (ChatServiceInactiveException) (UnexpectedErrorException)\"}}\n")
            .await
            .unwrap();
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));
    let error = signal
        .send(&item(ChannelKind::Signal, "group-one"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ChannelDeliveryError::Unreachable(ChannelKind::Signal)
    );
    assert!(error.retryable() && !error.may_have_delivered());
    server.await.unwrap();
}

#[tokio::test]
async fn signal_uses_stable_json_rpc_identity_and_handles_protocol_failures() {
    let directory = tempdir().unwrap();
    let socket = directory.path().join("signal.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut request = String::new();
        reader.read_line(&mut request).await.unwrap();
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(request["method"], "send");
        assert_eq!(request["id"], "11111111-1111-4111-8111-111111111111");
        assert_eq!(request["params"]["groupId"], "group-one");
        assert_eq!(request["params"]["account"], "+15550000");
        reader
            .get_mut()
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"result\":{\"timestamp\":12345}}\n")
            .await
            .unwrap();
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));
    let receipt = signal
        .send(&item(ChannelKind::Signal, "group-one"))
        .await
        .unwrap();
    assert_eq!(receipt.external_id, "12345");
    server.await.unwrap();

    let socket = directory.path().join("closed.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        drop(stream);
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));
    let error = signal
        .send(&item(ChannelKind::Signal, "group-one"))
        .await
        .unwrap_err();
    assert_eq!(error, ChannelDeliveryError::Transport(ChannelKind::Signal));
    assert!(error.retryable());
    server.await.unwrap();

    let socket = directory.path().join("rejected.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        stream.read_to_end(&mut request).await.unwrap();
        stream
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"error\":{\"code\":-1,\"message\":\"group missing\"}}\n")
            .await
            .unwrap();
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));
    assert!(matches!(
        signal.send(&item(ChannelKind::Signal, "group-one")).await,
        Err(ChannelDeliveryError::Rejected {
            kind: ChannelKind::Signal,
            ..
        })
    ));
    server.await.unwrap();

    let socket = directory.path().join("timeout.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_millis(20));
    assert_eq!(
        signal
            .send(&item(ChannelKind::Signal, "group-one"))
            .await
            .unwrap_err(),
        ChannelDeliveryError::Timeout(ChannelKind::Signal)
    );
    server.abort();
}

#[tokio::test]
async fn signal_sends_the_same_attachment_model_as_a_data_uri() {
    let directory = tempdir().unwrap();
    let socket = directory.path().join("signal-attachment.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut request = String::new();
        reader.read_line(&mut request).await.unwrap();
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(request["params"]["message"], "scene caption");
        assert_eq!(
            request["params"]["attachments"][0],
            "data:image/png;filename=scene.png;base64,cG5nIGJ5dGVz"
        );
        assert_eq!(
            request["params"]["attachments"][1],
            "data:image/jpeg;filename=detail.jpg;base64,anBlZyBieXRlcw=="
        );
        reader
            .get_mut()
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"result\":{\"timestamp\":12346}}\n")
            .await
            .unwrap();
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));
    let mut message = item(ChannelKind::Signal, "group-one");
    message.body = "scene caption".into();
    message.attachments.push(ChannelAttachment {
        file_name: "scene.png".into(),
        media_type: "image/png".into(),
        size: 9,
        sha256: "unused-by-adapter".into(),
        data_base64: "cG5nIGJ5dGVz".into(),
    });
    message.attachments.push(ChannelAttachment {
        file_name: "detail.jpg".into(),
        media_type: "image/jpeg".into(),
        size: 10,
        sha256: "unused-by-adapter".into(),
        data_base64: "anBlZyBieXRlcw==".into(),
    });

    assert_eq!(signal.send(&message).await.unwrap().external_id, "12346");
    server.await.unwrap();
}

#[tokio::test]
async fn dispatcher_fails_closed_when_a_channel_is_not_configured() {
    let channels = RealChannels::default();
    assert_eq!(
        channels
            .send(&item(ChannelKind::Telegram, "1"))
            .await
            .unwrap_err(),
        ChannelDeliveryError::NotConfigured(ChannelKind::Telegram)
    );
}

#[tokio::test]
async fn a_signal_item_is_sent_through_the_account_named_for_its_group() {
    let directory = tempdir().unwrap();
    let socket = directory.path().join("second.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut request = String::new();
        reader.read_line(&mut request).await.unwrap();
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(request["params"]["account"], "+15559999");
        reader
            .get_mut()
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"result\":{\"timestamp\":12345}}\n")
            .await
            .unwrap();
    });
    let channels = RealChannels {
        signal: Some(SignalClient::new(
            directory.path().join("default.sock"),
            "+15550000",
            Duration::from_secs(2),
        )),
        signal_extra: vec![SignalClient::new(
            &socket,
            "+15559999",
            Duration::from_secs(2),
        )],
        ..RealChannels::default()
    };
    let item = item(ChannelKind::Signal, "group-one");

    channels.send_as(&item, Some("+15559999")).await.unwrap();
    server.await.unwrap();
    // The default account's socket does not exist, and an unknown account is refused.
    assert_eq!(
        channels.send_as(&item, None).await.unwrap_err(),
        ChannelDeliveryError::Unreachable(ChannelKind::Signal)
    );
    assert_eq!(
        channels
            .send_as(&item, Some("+15558888"))
            .await
            .unwrap_err(),
        ChannelDeliveryError::NotConfigured(ChannelKind::Signal)
    );
}

#[tokio::test]
async fn a_signal_direct_destination_is_sent_to_a_recipient() {
    let directory = tempdir().unwrap();
    let socket = directory.path().join("direct.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut request = String::new();
        reader.read_line(&mut request).await.unwrap();
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(
            request["params"]["recipient"],
            serde_json::json!(["+15551111"])
        );
        assert!(request["params"].get("groupId").is_none());
        reader
            .get_mut()
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"11111111-1111-4111-8111-111111111111\",\"result\":{\"timestamp\":12345}}\n")
            .await
            .unwrap();
    });
    let signal = SignalClient::new(&socket, "+15550000", Duration::from_secs(2));

    signal
        .send(&item(ChannelKind::Signal, "direct:+15551111"))
        .await
        .unwrap();
    server.await.unwrap();
}
