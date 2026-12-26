//! Messages that wait for a peer on its driver's data inbox.

use super::write::CountingWriter;
use super::*;
use std::sync::atomic::AtomicUsize;

/// How often the peer sends if it gets no reply.
const REQUESTS: usize = 1000;

/// Sends `request` again and again, until a reply is written.
#[derive(Debug)]
struct Flood {
    request: Bytes,
    requests: Arc<AtomicUsize>,
    written: Arc<AtomicUsize>,
}

impl DriverStream for Flood {
    type Reader = Self;
    type Writer = CountingWriter;

    fn split(self, _fast_write: bool) -> (Self::Reader, Self::Writer) {
        let writer = CountingWriter(self.written.clone());
        (self, writer)
    }
}

impl AsyncRead for Flood {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.written.load(Ordering::Relaxed) > 0
            || self.requests.load(Ordering::Relaxed) == REQUESTS
        {
            return Poll::Pending;
        }

        self.requests.fetch_add(1, Ordering::Relaxed);
        buf.put_slice(&self.request);
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn a_peer_that_sends_without_a_pause_still_gets_queued_messages() {
    let (dealer, mut peer) = ready_connections(
        ConnectionConfig::new(Role::Client, SocketType::Dealer),
        ConnectionConfig::new(Role::Server, SocketType::Dealer),
    );
    peer.send_message(&Message::single("request")).unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let written = Arc::new(AtomicUsize::new(0));
    let stream = Flood {
        request: Bytes::from(drain_transmit(&mut peer)),
        requests: requests.clone(),
        written: written.clone(),
    };

    let (commands, inbox) = mpsc::channel(4);
    let (events, _event_inbox) = mpsc::channel(4);
    let (data, data_inbox) = crate::engine::data_inbox::channel(1);
    let data = crate::engine::data_inbox::SenderLanes::default().bind(&data);
    let reply = PeerDriverData::SendMessage(Message::single("reply"));
    data.try_send(reply).unwrap();
    // Room for all requests, since a full receive queue stops the reads.
    let (producer, _received) = yring::spsc(2 * REQUESTS);

    let driver = ConnectionDriver::new(stream, dealer, inbox, events, 1, CancellationToken::new())
        .with_actor_data_inbox(data_inbox)
        .with_recv_sink(RecvSink::Yring(YringSink {
            producer,
            signal: Box::new(|| {}),
            space: Arc::new(StateSignal::new()),
        }));
    commands
        .send(PeerDriverCommand::ActivateDataPlane)
        .await
        .unwrap();
    let task = tokio::spawn(driver.run());

    tokio::time::timeout(Duration::from_secs(5), async {
        while written.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no reply");
    task.abort();

    let requests = requests.load(Ordering::Relaxed);
    assert!(requests < REQUESTS, "the reply waits for the requests");
}
