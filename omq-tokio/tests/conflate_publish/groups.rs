//! A RADIO over UDP or DART does not learn the groups of a DISH, which drops
//! the messages of the others itself. They must not replace the ones it wants.

use omq_tokio::{
    ByteRateLimit, Context, ContextConfig, Endpoint, Message, NetworkRateLimits, Socket, SocketType,
};

use super::{DEADLINE, MESSAGES, number, numbered, read_to_last, receive, small_buffers};

const TRANSPORTS: &[&str] = &[
    "udp://127.0.0.1:0",
    #[cfg(feature = "dart")]
    "dart://127.0.0.1:0",
];

/// A conflating RADIO, and a DISH that joined `groups`.
async fn pair(context: &Context, endpoint: &str, groups: &[&'static str]) -> (Socket, Socket) {
    let dish = Socket::new(SocketType::Dish, small_buffers());
    for group in groups {
        dish.join(*group).await.unwrap();
    }
    let endpoint = dish
        .bind(endpoint.parse::<Endpoint>().unwrap())
        .await
        .unwrap();

    // The option leaves the HWM without an effect, so a low one is no reason
    // to lose a group.
    let options = small_buffers().conflate(true).send_hwm(1).linger(DEADLINE);
    let radio = context.socket(SocketType::Radio, options);
    radio.connect(endpoint.clone()).await.unwrap();
    if !matches!(endpoint, Endpoint::Udp { .. }) {
        radio.wait_connected(1, DEADLINE).await.unwrap();
    }

    (radio, dish)
}

/// A context whose sockets send 64 KiB/s, so that a burst waits in them.
fn slow_context() -> Context {
    let context = Context::with_config(ContextConfig { io_threads: 1 });
    context
        .set_network_rate_limits(NetworkRateLimits {
            ingress: None,
            egress: Some(ByteRateLimit::new(64 * 1024, 65_507)),
        })
        .unwrap();
    context
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_groups_do_not_replace_the_message_of_a_joined_one() {
    for endpoint in TRANSPORTS {
        for groups in [["t", "other"], ["other", "t"]] {
            let context = Context::new();
            let (radio, dish) = pair(&context, endpoint, &["t"]).await;
            for round in 0..100 {
                for group in groups {
                    radio.send(numbered(group, round)).await.unwrap();
                }
                let received = receive(&dish).await;
                assert_eq!(received, numbered("t", round), "{endpoint}: {groups:?}");
            }

            radio.close().await.unwrap();
            dish.close().await.unwrap();
        }
    }
}

/// The burst of each group waits in the RADIO, where only a message of the
/// same group replaces one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_ends_on_the_last_message_of_a_joined_group() {
    for endpoint in TRANSPORTS {
        let context = slow_context();
        let (radio, dish) = pair(&context, endpoint, &["t"]).await;
        for group in ["t", "other"] {
            super::publish(&radio, group).await;
        }

        let (closed, _) = tokio::join!(radio.close(), read_to_last(&dish, endpoint));
        closed.unwrap();
        dish.close().await.unwrap();
    }
}

/// More groups than the HWM: the latest message of each arrives, in the order
/// in which they were sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_joined_group_ends_on_its_last_message() {
    const GROUPS: [&str; 5] = ["a", "b", "c", "d", "e"];

    for endpoint in TRANSPORTS {
        let context = slow_context();
        let (radio, dish) = pair(&context, endpoint, &GROUPS).await;
        for round in 0..MESSAGES / 8 {
            for group in GROUPS {
                radio.send(numbered(group, round)).await.unwrap();
            }
        }

        let last = GROUPS.map(|group| numbered(group, MESSAGES / 8 - 1));
        let mut end: Vec<Message> = Vec::new();
        let mut received = 0;
        while end != last {
            let message = receive(&dish).await;
            received += 1;
            if number(&message) == MESSAGES / 8 - 1 {
                end.push(message);
            }
        }
        assert!(received < MESSAGES / 4, "{endpoint}: {received} were kept");

        radio.close().await.unwrap();
        dish.close().await.unwrap();
    }
}
