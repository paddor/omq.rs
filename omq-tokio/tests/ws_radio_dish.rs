#![cfg(feature = "ws")]

use std::time::Duration;

use bytes::Bytes;
use omq_proto::endpoint::Endpoint;
use omq_proto::message::Message;
use omq_proto::options::Options;
use omq_proto::proto::SocketType;
use omq_tokio::{MonitorEvent, Socket};

fn ws_endpoint(port: u16) -> Endpoint {
    format!("ws://127.0.0.1:{port}/").parse().unwrap()
}

fn get_port(ep: &Endpoint) -> u16 {
    match ep {
        Endpoint::Ws { port, .. } => *port,
        other => panic!("expected Ws, got {other:?}"),
    }
}

#[tokio::test]
async fn ws_radio_dish_basic() {
    let radio = Socket::new(SocketType::Radio, Options::default());
    let bound = radio.bind(ws_endpoint(0)).await.unwrap();
    let port = get_port(&bound);

    let dish = Socket::new(SocketType::Dish, Options::default());
    dish.join("weather").await.unwrap();
    dish.connect(ws_endpoint(port)).await.unwrap();

    tokio::time::sleep(Duration::from_millis(300)).await;

    radio
        .send(Message::multipart([
            Bytes::from_static(b"weather"),
            Bytes::from_static(b"sunny"),
        ]))
        .await
        .unwrap();

    let msg = tokio::time::timeout(Duration::from_secs(5), dish.recv())
        .await
        .expect("recv timed out")
        .unwrap();

    assert_eq!(msg.part_bytes(0).unwrap(), &b"weather"[..]);
    assert_eq!(msg.part_bytes(1).unwrap(), &b"sunny"[..]);
}

#[tokio::test]
async fn ws_radio_dish_leave() {
    let radio = Socket::new(SocketType::Radio, Options::default());
    let bound = radio.bind(ws_endpoint(0)).await.unwrap();
    let port = get_port(&bound);

    let dish = Socket::new(SocketType::Dish, Options::default());
    dish.join("weather").await.unwrap();
    dish.connect(ws_endpoint(port)).await.unwrap();

    tokio::time::sleep(Duration::from_millis(300)).await;

    radio
        .send(Message::multipart([
            Bytes::from_static(b"weather"),
            Bytes::from_static(b"sunny"),
        ]))
        .await
        .unwrap();

    let msg = tokio::time::timeout(Duration::from_secs(5), dish.recv())
        .await
        .expect("recv timed out")
        .unwrap();
    assert_eq!(msg.part_bytes(0).unwrap(), &b"weather"[..]);

    dish.leave("weather").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    radio
        .send(Message::multipart([
            Bytes::from_static(b"weather"),
            Bytes::from_static(b"rain"),
        ]))
        .await
        .unwrap();

    let result = tokio::time::timeout(Duration::from_millis(500), dish.recv()).await;
    assert!(result.is_err(), "message should not arrive after leave");
}

/// RADIO drops only for a DISH that is a whole send HWM behind.
#[tokio::test]
async fn a_ws_radio_keeps_a_burst_below_the_send_hwm() {
    const BURST: u32 = 5_000;
    const HWM: u32 = 10_000;

    let radio = Socket::new(SocketType::Radio, Options::default().send_hwm(HWM));
    let endpoint = radio.bind(ws_endpoint(0)).await.unwrap();
    let dish = Socket::new(SocketType::Dish, Options::default().recv_hwm(HWM));
    dish.join("weather").await.unwrap();
    let mut monitor = radio.monitor();
    dish.connect(endpoint).await.unwrap();
    let joined = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::JoinReceived { .. }
        ) {}
    };
    tokio::time::timeout(Duration::from_secs(5), joined)
        .await
        .expect("the join");

    for sequence in 0..BURST {
        let body = Bytes::copy_from_slice(&sequence.to_be_bytes());
        let message = Message::multipart([Bytes::from_static(b"weather"), body]);
        radio.send(message).await.unwrap();
    }

    for sequence in 0..BURST {
        let message = tokio::time::timeout(Duration::from_secs(5), dish.recv())
            .await
            .unwrap_or_else(|_| panic!("message {sequence} of the burst never arrived"))
            .unwrap();
        assert_eq!(message.part_slice(1).unwrap(), sequence.to_be_bytes());
    }
}
