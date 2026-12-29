//! Close reasons come from the peer. They must not reach an error or a
//! monitor event with control characters, nor get lost.

use super::*;

const REASON: &[u8] = b"\x1b[31mbye\r\nforged";
const SANITIZED: &str = "closed by peer:  [31mbye  forged (code 7)";

#[tokio::test]
async fn failed_setup_reports_the_sanitized_close_reason() {
    let options = self_signed_options();
    let cert = options.quic.server_cert_pem.clone().unwrap();
    let pull = crate::Socket::new(omq_proto::SocketType::Pull, options);
    let mut monitor = pull.monitor();
    let Endpoint::Quic { port, .. } = pull.bind("quic://127.0.0.1:0").await.unwrap() else {
        unreachable!()
    };

    raw_connection(([127, 0, 0, 1], port).into(), &cert, ALPN)
        .await
        .unwrap()
        .close(7_u32.into(), REASON);

    let reason = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let crate::MonitorEvent::HandshakeFailed { reason, .. } =
                monitor.recv().await.unwrap()
            {
                break reason;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(reason, format!("QUIC accept: {SANITIZED}"));
    pull.close().await.unwrap();
}

/// `written` prefixes the reason in errors of the driver's chunk writes.
async fn assert_stream_errors(stream: QuicStream, written: &str) {
    let expected = format!("connection lost: {SANITIZED}");
    let (mut recv, mut send) = stream.into_split();
    tokio::time::timeout(Duration::from_secs(5), async {
        let read = recv.read_to_end(&mut Vec::new()).await.unwrap_err();
        assert_eq!(read.kind(), std::io::ErrorKind::ConnectionReset);
        assert_eq!(read.to_string(), expected);
        let write = send.write_all(b"x").await.unwrap_err();
        assert_eq!(write.to_string(), expected);

        let mut chunks = [bytes::Bytes::from_static(b"x")];
        let write = std::future::poll_fn(|cx| send.poll_write_chunks(cx, &mut chunks))
            .await
            .unwrap_err();
        assert_eq!(write.to_string(), format!("{written}: {SANITIZED}"));

        let shutdown = send.shutdown().await.unwrap_err();
        assert!(shutdown.to_string().ends_with(SANITIZED), "{shutdown}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stream_errors_carry_the_sanitized_close_reason() {
    let (client, _send, _recv, stream) = established(Options::default()).await;
    client.close(7_u32.into(), REASON);
    assert_stream_errors(stream, "connection lost").await;
}

#[cfg(feature = "webtransport")]
#[tokio::test]
async fn web_stream_errors_carry_the_sanitized_close_reason() {
    let mut fixture = web_wire::web_listener(&[]).await;
    let session = web_wire::web_session(&fixture, None).await.unwrap();
    // Held to the end: a dropped send half would end the stream first.
    let (mut data, _data_recv) = session.open_bi().await.unwrap();
    let (mut control, _control_recv) = session.open_bi().await.unwrap();
    data.write_all(&super::super::web::DATA_PREFACE)
        .await
        .unwrap();
    control.write_all(&liveness::PREFACE).await.unwrap();
    let stream = fixture.next().await.expect("peer delivered");
    let connection: &quinn::Connection = &session;
    connection.close(7_u32.into(), REASON);
    assert_stream_errors(stream, "session error: connection error").await;
}
