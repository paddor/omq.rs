use super::*;

#[test]
fn try_new_returns_invalid_options() {
    assert!(matches!(
        Socket::try_new(
            SocketType::Pair,
            Options::default().identity(omq_proto::generated_identity(7))
        ),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        Socket::try_new(SocketType::Pair, Options::default().conflate(true)),
        Err(Error::Config(_))
    ));
}

/// Only such a socket may ever be told that its application never receives.
#[test]
fn a_native_socket_without_a_fan_in_knows_that_it_never_received() {
    for (socket_type, native, knows) in [
        (SocketType::Dealer, true, true),
        (SocketType::Dealer, false, false),
        (SocketType::Pull, true, false),
    ] {
        let parts = ReceiveParts::new(socket_type, &Options::default(), native);
        let never_received = parts.recv_tx.never_received();
        assert_eq!(never_received, knows, "{socket_type:?}, native {native}");
    }
}

/// A receive that finds one queue empty must not clear the signal for a
/// message in the other.
#[test]
fn the_fan_in_queue_has_a_signal_of_its_own() {
    for socket_type in [SocketType::Sub, SocketType::Dish, SocketType::Pull] {
        let handles = ReceiveParts::new(socket_type, &Options::default(), true).spsc;
        handles.recv_signal.mark();
        let _ = handles.fanin.as_ref().unwrap().try_recv();
        assert!(!handles.recv_signal.is_idle(), "{socket_type:?}");
    }
}
