use super::*;

#[test]
fn lifecycle_errors_keep_their_errno_and_endpoint_in_monitor_frames() {
    let endpoint: omq_tokio::Endpoint = "inproc://monitor-lifecycle".parse().unwrap();
    // Windows sockets have error numbers of their own.
    let code = if cfg!(windows) {
        10048
    } else {
        libc::EADDRINUSE
    };
    let error = omq_tokio::Error::Io(std::io::Error::from_raw_os_error(code));
    let failure = omq_tokio::MonitorFailure::from(&error);
    assert_eq!(failure.os_error, Some(code));
    for (event, expected) in [
        (
            omq_tokio::MonitorEvent::BindFailed {
                endpoint: endpoint.clone(),
                failure: failure.clone(),
            },
            0x0010,
        ),
        (
            omq_tokio::MonitorEvent::AcceptFailed {
                endpoint: endpoint.clone(),
                peer_ident: None,
                failure,
            },
            0x0040,
        ),
    ] {
        assert_eq!(
            Translator::default().translate(&event),
            [((expected, libc::EADDRINUSE), endpoint.to_string())]
        );
        let frame = monitor_frame(expected, libc::EADDRINUSE, &endpoint.to_string());
        assert_eq!(
            &frame.part_bytes(0).unwrap()[2..],
            &libc::EADDRINUSE.to_le_bytes()
        );
    }
    assert_eq!(
        Translator::default().translate(&omq_tokio::MonitorEvent::EndpointClosed {
            endpoint: endpoint.clone()
        }),
        [((0x0080, 0), endpoint.to_string())]
    );
}

/// A STREAM connection has no handshake that ends. Afterwards nothing is left
/// of it, or a monitor would grow with each connection.
#[test]
fn an_ended_connection_without_a_handshake_is_forgotten() {
    use omq_tokio::proto::command::PeerProperties;
    let endpoint: omq_tokio::Endpoint = "tcp://127.0.0.1:1234".parse().unwrap();
    let peer_ident = omq_tokio::PeerIdent::Socket("127.0.0.1:2345".parse().unwrap());
    let peer = omq_tokio::PeerInfo {
        authentication: std::sync::Arc::default(),
        diagnostics: omq_tokio::PeerDiagnostics {
            endpoint: endpoint.to_string(),
            local_address: None,
            remote_address: None,
        },
        connection_id: 7,
        peer_address: None,
        peer_identity: None,
        peer_properties: std::sync::Arc::new(PeerProperties::default()),
        zmtp_version: (0, 0),
    };

    let mut translator = Translator::default();
    translator.translate(&omq_tokio::MonitorEvent::Accepted {
        endpoint: endpoint.clone(),
        peer_ident: peer_ident.clone(),
        connection_id: 7,
    });
    translator.translate(&omq_tokio::MonitorEvent::Disconnected {
        endpoint: endpoint.clone(),
        peer,
        reason: omq_tokio::DisconnectReason::PeerClosed,
    });

    // Refused before it became a connection, so nothing disconnects.
    let refused = translator.translate(&omq_tokio::MonitorEvent::HandshakeFailed {
        endpoint,
        peer_ident,
        auth_status: None,
        reason: "socket pending-handshake limit reached".into(),
    });
    assert_eq!(refused.len(), 1, "{refused:?}");
}

#[test]
fn connect_retry_monitor_values_preserve_delay_and_saturate() {
    for (duration, expected) in [
        (std::time::Duration::from_millis(17), 17),
        (std::time::Duration::MAX, i32::MAX),
    ] {
        let endpoint: omq_tokio::Endpoint = "tcp://127.0.0.1:1234".parse().unwrap();
        let events = Translator::default().translate(&omq_tokio::MonitorEvent::ConnectDelayed {
            endpoint: endpoint.clone(),
            retry_in: duration,
            attempt: 1,
        });
        assert_eq!(
            events,
            [
                ((0x0002, crate::error::EINPROGRESS), endpoint.to_string()),
                ((0x0080, 0), endpoint.to_string()),
                ((0x0004, expected), endpoint.to_string())
            ]
        );
    }
}

#[test]
fn non_io_bind_errors_keep_the_c_error_code() {
    use omq_tokio::Error;
    for error in [
        Error::Config("bad".into()),
        Error::UnsupportedScheme("bad".into()),
        Error::Protocol("bad".into()),
        Error::WouldBlock,
    ] {
        assert_eq!(
            translate::failure_errno(&(&error).into()),
            crate::error::map_omq_err(&error)
        );
    }
}

#[tokio::test]
async fn lagged_bridge_forwards_the_next_retained_event() {
    let socket = omq_tokio::Socket::new(
        omq_tokio::SocketType::Pull,
        omq_tokio::Options::default().monitor_capacity(1),
    );
    let mut stream = socket.monitor();
    socket.bind("inproc://lag-first").await.unwrap();
    let last = socket.bind("inproc://lag-last").await.unwrap();
    let event = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        next_monitor_event(&mut stream, &mut Translator::default()),
    )
    .await
    .unwrap();
    assert!(
        matches!(event, Some(omq_tokio::MonitorEvent::Listening { endpoint }) if endpoint == last)
    );
    socket.close().await.unwrap();
}
