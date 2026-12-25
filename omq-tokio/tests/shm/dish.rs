//! A DISH receives over SHM and over other transports at the same time.

use super::{DEADLINE, endpoint, options};
use omq_tokio::{Context, Endpoint, Error, Message, MonitorEvent, Socket, SocketType, blocking};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Wait for a message, and maybe take more that are there.
type Receive = fn(blocking::Socket, &mut dyn FnMut(Message) -> bool);

const RECEIVES: [(&str, Duration, Receive); 5] = [
    ("async recv", Duration::ZERO, |dish, take| {
        let dish = dish.into_async();
        let receive = || tokio::runtime::Handle::current().block_on(dish.recv());
        while receive().is_ok_and(&mut *take) {}
    }),
    ("async recv_many", Duration::ZERO, |dish, take| {
        let dish = dish.into_async();
        let receive = || tokio::runtime::Handle::current().block_on(dish.recv_many(3));
        while receive().is_ok_and(|messages| messages.into_iter().all(&mut *take)) {}
    }),
    ("blocking recv", Duration::ZERO, |dish, take| {
        while dish.recv().is_ok_and(&mut *take) {}
    }),
    ("spinning recv", Duration::MAX, |dish, take| {
        while dish.recv().is_ok_and(&mut *take) {}
    }),
    ("try_recv", Duration::ZERO, |dish, take| {
        let receive = || match dish.try_recv() {
            Err(Error::WouldBlock) => Ok(None),
            result => result.map(Some),
        };
        while receive().is_ok_and(|message| message.is_none_or(&mut *take)) {
            std::thread::yield_now();
        }
    }),
];

async fn radio(context: &Context, address: Endpoint, dish: &Socket) -> Socket {
    let mut options = options();
    options.xpub_nodrop = true;
    let radio = context.socket(SocketType::Radio, options);
    let mut events = radio.monitor();
    let address = radio.bind(address).await.unwrap();
    // DART joins with its handshake and reports no event.
    let joins_with_handshake = address.to_string().starts_with("dart:");
    dish.connect(address).await.unwrap();
    radio.wait_connected(1, DEADLINE).await.unwrap();
    while !joins_with_handshake
        && !matches!(events.recv().await, Ok(MonitorEvent::JoinReceived { .. }))
    {}

    radio
}

/// The messages of a RADIO behind the queue that no receive looked at made the
/// receive spin. So it runs on a thread that may hang.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dish_receives_over_several_transports() {
    const MESSAGES: u8 = 100;
    let tcp = || "tcp://127.0.0.1:0".parse::<Endpoint>().unwrap();
    let pairs = || {
        [
            [endpoint(), tcp()],
            [tcp(), endpoint()],
            #[cfg(feature = "dart")]
            ["dart://127.0.0.1:0".parse().unwrap(), tcp()],
        ]
    };
    for (name, spin, receive) in RECEIVES {
        for addresses in pairs() {
            let pair = addresses.clone().map(|address| address.to_string());
            let context = Context::new();
            let mut options = options();
            options.recv_spin = spin;
            let dish = context.blocking_socket(SocketType::Dish, options);
            let local = dish.clone_shared().into_async();
            local.join("group").await.unwrap();

            for (index, address) in (0_u8..).zip(addresses) {
                let radio = radio(&context, address, &local).await;
                tokio::spawn(async move {
                    for number in 0..MESSAGES {
                        let body = vec![index, number];
                        radio.send_group("group", body).await.unwrap();
                    }
                    std::future::pending::<()>().await;
                });
            }

            let (sender, received) = mpsc::channel();
            let runtime = tokio::runtime::Handle::current();
            std::thread::spawn(move || {
                let _runtime = runtime.enter();
                receive(dish, &mut |message| {
                    sender.send(message.part_bytes(1).unwrap()).is_ok()
                });
            });

            let deadline = Instant::now() + DEADLINE;
            let mut next = [0, 0];
            while next != [MESSAGES; 2] {
                let left = deadline.saturating_duration_since(Instant::now());
                let body = received
                    .recv_timeout(left)
                    .unwrap_or_else(|_| panic!("{name} from {pair:?}: got {next:?}"));
                let count = &mut next[usize::from(body[0])];
                assert_eq!(body[1], *count, "{name}");
                *count += 1;
            }
        }
    }
}
