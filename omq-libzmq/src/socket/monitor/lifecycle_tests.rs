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
