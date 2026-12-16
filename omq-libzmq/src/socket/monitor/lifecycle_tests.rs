use super::*;

#[test]
fn lifecycle_errors_keep_their_errno_and_endpoint_in_monitor_frames() {
    let endpoint: omq_tokio::Endpoint = "inproc://monitor-lifecycle".parse().unwrap();
    let error = omq_tokio::Error::Io(std::io::Error::from_raw_os_error(libc::EADDRINUSE));
    let failure = omq_tokio::MonitorFailure::from(&error);
    assert_eq!(failure.os_error, Some(libc::EADDRINUSE));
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
        let (id, value, address) = monitor_event_to_zmq(&event).unwrap();
        assert_eq!(id, expected);
        assert_eq!(value, libc::EADDRINUSE);
        assert_eq!(address, endpoint.to_string());
        let frame = monitor_frame(id, value, &address);
        assert_eq!(
            &frame.part_bytes(0).unwrap()[2..],
            &libc::EADDRINUSE.to_le_bytes()
        );
    }
    assert_eq!(
        monitor_event_to_zmq(&omq_tokio::MonitorEvent::EndpointClosed {
            endpoint: endpoint.clone()
        }),
        Some((0x0080, 0, endpoint.to_string()))
    );
}

#[test]
fn connect_retry_monitor_values_preserve_delay_and_saturate() {
    for (duration, expected) in [
        (std::time::Duration::from_millis(17), 17),
        (std::time::Duration::MAX, i32::MAX),
    ] {
        let endpoint: omq_tokio::Endpoint = "inproc://retry-monitor".parse().unwrap();
        let events: Vec<_> = monitor_events_to_zmq(&omq_tokio::MonitorEvent::ConnectDelayed {
            endpoint: endpoint.clone(),
            retry_in: duration,
            attempt: 1,
        })
        .collect();
        assert_eq!(
            events,
            vec![
                (0x0002, 0, endpoint.to_string()),
                (0x0004, expected, endpoint.to_string())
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
            monitor_failure_errno(&(&error).into()),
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
        next_monitor_event(&mut stream),
    )
    .await
    .unwrap();
    assert!(
        matches!(event, Some(omq_tokio::MonitorEvent::Listening { endpoint }) if endpoint == last)
    );
    socket.close().await.unwrap();
}
