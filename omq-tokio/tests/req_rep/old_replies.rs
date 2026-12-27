//! What a REQ has received when it sends a request is not the reply to that one.

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Message, Options, Socket, SocketType};

const TIMEOUT: Duration = Duration::from_secs(5);

/// Answers the next request with `replies`.
async fn answer(router: &Socket, replies: &[&'static str]) {
    let request = tokio::time::timeout(TIMEOUT, router.recv()).await;
    let client = request.unwrap().unwrap().part_bytes(0).unwrap();
    for reply in replies {
        let reply = Bytes::from_static(reply.as_bytes());
        let reply = Message::multipart([client.clone(), Bytes::new(), reply]);
        router.send(reply).await.unwrap();
    }
}

async fn reply(req: &Socket) -> Message {
    let reply = tokio::time::timeout(TIMEOUT, req.recv()).await;
    reply.expect("no reply").unwrap()
}

async fn takes_the_reply_to_its_request(req: &Socket, router: &Socket) {
    for round in 0..3 {
        // The spare replies arrive before the next request.
        req.send(Message::single("request")).await.unwrap();
        answer(router, &["first", "spare", "spare"]).await;
        assert_eq!(reply(req).await, Message::single("first"));
        tokio::time::sleep(Duration::from_millis(50)).await;

        if round == 1 {
            req.try_send(Message::single("next")).unwrap();
        } else {
            req.send(Message::single("next")).await.unwrap();
        }
        answer(router, &["next"]).await;
        assert_eq!(reply(req).await, Message::single("next"));
    }
}

#[tokio::test]
async fn a_spare_reply_is_not_taken_for_the_next_one() {
    for endpoint in [super::tcp_ep(0), super::inproc_ep("spare-reply")] {
        let router = Socket::new(SocketType::Router, Options::default());
        let endpoint = router.bind(endpoint).await.unwrap();
        let req = Socket::new(SocketType::Req, Options::default());
        req.connect(endpoint).await.unwrap();
        takes_the_reply_to_its_request(&req, &router).await;
    }
}

#[tokio::test]
async fn a_relaxed_req_takes_no_reply_to_the_request_before() {
    let router = Socket::new(SocketType::Router, Options::default());
    let endpoint = router.bind(super::tcp_ep(0)).await.unwrap();
    let req = Socket::new(SocketType::Req, Options::default());
    req.connect(endpoint).await.unwrap();
    req.set_req_rules(true, false);

    req.send(Message::single("one")).await.unwrap();
    answer(&router, &["to one"]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    req.send(Message::single("two")).await.unwrap();
    answer(&router, &["to two"]).await;
    assert_eq!(reply(&req).await, Message::single("to two"));
}
