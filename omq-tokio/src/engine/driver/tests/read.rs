use super::*;

#[test]
fn recv_buf_pool_reuses_bounded_buffers() {
    let pool = RecvBufPool::new();
    let mut buf = pool.take(256 * 1024);
    buf.extend_from_slice(&[7; 1024]);
    let capacity = buf.capacity();
    pool.give(buf);

    assert_eq!(pool.inner.lock().buffers.len(), 1);
    let reused = pool.take(128 * 1024);
    assert_eq!(reused.len(), 0);
    assert!(reused.capacity() >= capacity);
    assert_eq!(pool.inner.lock().retained_bytes, 0);
}

#[test]
fn recv_buf_pool_does_not_retain_huge_buffers() {
    let pool = RecvBufPool::new();
    pool.give(BytesMut::with_capacity(RECV_POOL_MAX_BUFFER_BYTES + 1));
    let guard = pool.inner.lock();
    assert_eq!(guard.buffers.len(), 0);
    assert_eq!(guard.retained_bytes, 0);
}

#[test]
fn recv_buf_pool_allocates_when_no_buffer_fits() {
    let pool = RecvBufPool::new();
    pool.give(BytesMut::with_capacity(128 * 1024));
    let buffer = pool.take(192 * 1024);
    assert!(buffer.is_empty());
    assert_eq!(buffer.capacity(), 192 * 1024);
    assert_eq!(pooled_capacities(&pool), [128 * 1024]);
}

#[test]
fn recv_buf_pool_takes_the_smallest_buffer_up_to_twice_the_size() {
    const KIB: usize = 1024;

    let pool = RecvBufPool::new();
    for capacity in [512 * KIB, 192 * KIB, 256 * KIB, 128 * KIB] {
        pool.give(BytesMut::with_capacity(capacity));
    }

    assert_eq!(pool.take(160 * KIB).capacity(), 192 * KIB);
    assert_eq!(pool.take(160 * KIB).capacity(), 256 * KIB);
    assert_eq!(pool.take(160 * KIB).capacity(), 160 * KIB);
    assert_eq!(pooled_capacities(&pool), [128 * KIB, 512 * KIB]);
    assert_eq!(pool.inner.lock().retained_bytes, 640 * KIB);
}

#[test]
fn recv_buf_pool_takes_the_last_returned_of_equal_buffers() {
    let pool = RecvBufPool::new();
    let first = BytesMut::with_capacity(256 * 1024);
    let second = BytesMut::with_capacity(256 * 1024);
    let latest = second.as_ptr();
    pool.give(first);
    pool.give(second);

    assert_eq!(pool.take(256 * 1024).as_ptr(), latest);
}

#[test]
fn full_recv_buf_pool_evicts_its_largest_buffer_for_a_smaller_one() {
    let pool = RecvBufPool::new();
    let full = RECV_POOL_MAX_RETAINED_BYTES / RECV_POOL_MAX_BUFFER_BYTES;
    for _ in 0..full {
        pool.give(BytesMut::with_capacity(RECV_POOL_MAX_BUFFER_BYTES));
    }

    pool.give(BytesMut::with_capacity(128 * 1024));

    let mut expected = vec![RECV_POOL_MAX_BUFFER_BYTES; full - 1];
    expected.insert(0, 128 * 1024);
    assert_eq!(pooled_capacities(&pool), expected);
}

/// A larger buffer replaces small ones only once enough are evicted, one
/// for each buffer returned.
#[test]
fn full_recv_buf_pool_evicts_its_smallest_buffers_for_a_larger_one() {
    const SMALL: usize = 1024 * 1024;

    let pool = RecvBufPool::new();
    let full = RECV_POOL_MAX_RETAINED_BYTES / SMALL;
    for _ in 0..full {
        pool.give(BytesMut::with_capacity(SMALL));
    }

    let evictions = RECV_POOL_MAX_BUFFER_BYTES / SMALL;
    for _ in 1..evictions {
        pool.give(BytesMut::with_capacity(RECV_POOL_MAX_BUFFER_BYTES));
    }
    assert_eq!(pooled_capacities(&pool), vec![SMALL; full - evictions + 1]);

    pool.give(BytesMut::with_capacity(RECV_POOL_MAX_BUFFER_BYTES));
    let mut expected = vec![SMALL; full - evictions];
    expected.push(RECV_POOL_MAX_BUFFER_BYTES);
    assert_eq!(pooled_capacities(&pool), expected);
    assert_eq!(
        pool.inner.lock().retained_bytes,
        RECV_POOL_MAX_RETAINED_BYTES
    );
}

#[test]
fn recv_buf_pool_caps_its_buffer_count() {
    let pool = RecvBufPool::new();
    for _ in 0..=RECV_POOL_MAX_BUFFERS {
        pool.give(BytesMut::with_capacity(64 * 1024));
    }

    assert_eq!(pool.inner.lock().buffers.len(), RECV_POOL_MAX_BUFFERS);
}

fn pooled_capacities(pool: &RecvBufPool) -> Vec<usize> {
    let guard = pool.inner.lock();
    guard.buffers.iter().map(BytesMut::capacity).collect()
}

#[test]
fn recv_buf_pool_caps_total_retained_bytes() {
    const BUFFER_BYTES: usize = 1024 * 1024;

    let pool = RecvBufPool::new();
    let buffer_count = (RECV_POOL_MAX_RETAINED_BYTES / BUFFER_BYTES) + 2;

    for _ in 0..buffer_count {
        pool.give(BytesMut::with_capacity(BUFFER_BYTES));
    }

    let guard = pool.inner.lock();
    assert!(guard.retained_bytes <= RECV_POOL_MAX_RETAINED_BYTES);
    assert_eq!(
        guard.buffers.len(),
        RECV_POOL_MAX_RETAINED_BYTES / BUFFER_BYTES
    );
}

#[test]
fn recv_buf_pool_waits_for_last_payload_clone() {
    let pool = RecvBufPool::new();
    let mut buf = pool.take(4 * 1024 * 1024);
    buf.extend_from_slice(b"payload");
    let payload = pool.payload(buf, 0..7);
    let clone = payload.clone();

    drop(payload);
    assert_eq!(pool.inner.lock().buffers.len(), 0);

    drop(clone);
    let guard = pool.inner.lock();
    assert_eq!(guard.buffers.len(), 1);
    assert!(guard.retained_bytes >= 4 * 1024 * 1024);
}

/// A CURVE body's plaintext starts past its MESSAGE header.
#[test]
fn pooled_payload_covers_only_its_range() {
    let pool = RecvBufPool::new();
    let mut buf = pool.take(1024);
    buf.extend_from_slice(b"headerplaintext!");
    let payload = pool.payload(buf, 6..15);
    assert_eq!(payload.as_slice(), b"plaintext");

    let mut body = payload.try_into_mut().unwrap();
    body.copy_from_slice(b"PLAINTEXT");
    assert_eq!(omq_proto::Payload::from(body).as_slice(), b"PLAINTEXT");
}

#[test]
fn recv_buf_pool_does_not_outlive_its_owners() {
    let pool = RecvBufPool::new();
    let weak = Arc::downgrade(&pool);
    let payload = pool.payload(pool.take(4 * 1024 * 1024), 0..0);

    drop(pool);
    assert!(weak.upgrade().is_none());

    drop(payload);
}

#[test]
fn recv_buf_pool_accepts_concurrent_last_owner_drops() {
    const BUFFER_COUNT: usize = 16;
    const BUFFER_BYTES: usize = 1024 * 1024;

    let pool = RecvBufPool::new();
    let payloads = (0..BUFFER_COUNT)
        .map(|_| pool.payload(pool.take(BUFFER_BYTES), 0..0))
        .collect::<Vec<_>>();

    std::thread::scope(|scope| {
        for payload in payloads {
            scope.spawn(move || drop(payload));
        }
    });

    let guard = pool.inner.lock();
    assert_eq!(guard.buffers.len(), BUFFER_COUNT);
    assert_eq!(guard.retained_bytes, BUFFER_COUNT * BUFFER_BYTES);
}

#[tokio::test]
async fn accepted_large_read_keeps_one_allocation_through_completion() {
    let declared = RECV_POOL_MAX_BUFFER_BYTES * 2;
    let (_, mut pull) = ready_connections(
        ConnectionConfig::new(Role::Client, SocketType::Push),
        ConnectionConfig::new(Role::Server, SocketType::Pull)
            .max_message_size(declared + size_of::<omq_proto::Payload>()),
    );

    let prefix = b"buffered prefix";
    let mut wire = vec![0x02];
    wire.extend_from_slice(&(declared as u64).to_be_bytes());
    wire.extend_from_slice(prefix);
    pull.handle_input(Bytes::from(wire)).unwrap();

    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    let mut pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();

    let ReceiveBody::Stream {
        buf,
        pool: body_pool,
    } = &pending.buf
    else {
        panic!("expected an owned receive buffer");
    };

    assert!(body_pool.is_none());
    assert_eq!(buf.capacity(), declared);
    let allocation = buf.as_ptr();
    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);

    while !pending.complete() {
        pending.read(&mut reader).await.unwrap();
        let ReceiveBody::Stream { buf, .. } = &pending.buf else {
            unreachable!()
        };

        assert_eq!(buf.as_ptr(), allocation, "receive body moved during a read");
        assert_eq!(buf.capacity(), declared);
    }

    pending.finish(&mut pull).unwrap();
    let message = pull.poll_message().unwrap();
    let body = message.part_bytes(0).unwrap();
    assert_eq!(body.as_ptr(), allocation);
    assert_eq!(&body[..prefix.len()], prefix);
    assert!(body[prefix.len()..].iter().all(|byte| *byte == b'!'));
}

/// A connection that declared a body the pool takes, with `prefix` buffered.
fn declared_body(declared: usize, prefix: &[u8]) -> Connection {
    let (_, mut pull) = ready_push_pull_connections();
    let mut wire = vec![0x02];
    wire.extend_from_slice(&(declared as u64).to_be_bytes());
    wire.extend_from_slice(prefix);
    pull.handle_input(Bytes::from(wire)).unwrap();

    pull
}

#[tokio::test]
async fn pooled_reader_takes_bodies_up_to_the_limit_from_its_pool() {
    let mut pull = declared_body(1024 * 1024, b"buffered prefix");
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    let pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();

    let ReceiveBody::Stream {
        pool: body_pool, ..
    } = &pending.buf
    else {
        panic!("expected a stream receive buffer");
    };
    assert!(body_pool.is_some());
}

/// A pooled body is the receiver's alone: it opens for writing in place and
/// still returns to the pool.
#[tokio::test]
async fn pooled_body_opens_for_writing_and_returns_to_its_pool() {
    let declared = 1024 * 1024;
    let prefix = b"buffered prefix";
    let mut pull = declared_body(declared, prefix);
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    let mut pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();
    let ReceiveBody::Stream { buf, .. } = &pending.buf else {
        panic!("expected a stream receive buffer");
    };
    let allocation = buf.as_ptr();
    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);

    while !pending.complete() {
        pending.read(&mut reader).await.unwrap();
    }

    pending.finish(&mut pull).unwrap();
    let message = pull.poll_message().unwrap();
    let mut body = message
        .into_payloads()
        .next()
        .unwrap()
        .try_into_mut()
        .unwrap();
    assert_eq!(body.as_ptr(), allocation);
    assert_eq!(&body[..prefix.len()], prefix);

    body[0] = b'?';
    let body = omq_proto::Payload::from(body);
    assert_eq!(body.as_slice()[0], b'?');
    assert_eq!(pool.inner.lock().buffers.len(), 0);

    drop(body);
    assert_eq!(pool.inner.lock().buffers.len(), 1);
}

/// Receive budgets charge a body's whole buffer, so a much larger pooled
/// buffer must not hold a body.
#[tokio::test]
async fn pooled_body_retains_at_most_twice_its_size() {
    let declared = 1024 * 1024;
    let prefix = b"buffered prefix";
    let mut pull = declared_body(declared, prefix);
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    pool.give(BytesMut::with_capacity(RECV_POOL_MAX_BUFFER_BYTES));
    let mut pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();
    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);

    while !pending.complete() {
        pending.read(&mut reader).await.unwrap();
    }

    pending.finish(&mut pull).unwrap();
    let retained = pull.poll_message().unwrap().retained_size().unwrap();
    assert!(retained <= 2 * declared, "retained {retained} bytes");
}

/// Without a pool, such a body gets one whole allocation of its own, so the
/// receiver ends up as its only owner.
#[tokio::test]
async fn unique_large_body_skips_the_pool_and_stays_unique() {
    let declared = 1024 * 1024;
    let prefix = b"buffered prefix";
    let mut pull = declared_body(declared, prefix);

    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut pending = PendingLargeRead::begin(&mut pull, &config, None)
        .unwrap()
        .unwrap();

    let ReceiveBody::Stream {
        buf,
        pool: body_pool,
    } = &pending.buf
    else {
        panic!("expected an owned receive buffer");
    };

    assert!(body_pool.is_none());
    assert_eq!(buf.capacity(), declared);
    let allocation = buf.as_ptr();
    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);

    while !pending.complete() {
        pending.read(&mut reader).await.unwrap();
    }

    pending.finish(&mut pull).unwrap();
    let body = pull.poll_message().unwrap().into_bytes().unwrap();
    assert_eq!(body.as_ptr(), allocation);
    assert_eq!(&body[..prefix.len()], prefix);
    let body = body
        .try_into_mut()
        .expect("the receiver owns the body alone");
    assert!(body[prefix.len()..].iter().all(|byte| *byte == b'!'));
}

#[tokio::test]
async fn unpooled_large_read_grows_with_received_bytes() {
    let declared = RECV_POOL_MAX_BUFFER_BYTES * 2;
    let prefix = b"buffered prefix";
    let (_, mut pull) = ready_push_pull_connections();

    let mut wire = vec![0x02];
    wire.extend_from_slice(&(declared as u64).to_be_bytes());
    wire.extend_from_slice(prefix);
    pull.handle_input(Bytes::from(wire)).unwrap();

    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    let mut pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();

    let ReceiveBody::Growing(buf) = &pending.buf else {
        panic!("expected a growing receive buffer");
    };

    assert_eq!(buf.as_slice(), prefix);
    assert!(
        buf.capacity() <= prefix.len() + 64 * 1024,
        "a header allocated the entire declared body: {} bytes",
        buf.capacity()
    );

    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);
    while !pending.complete() {
        let before = pending.filled();
        let n = pending.read(&mut reader).await.unwrap();
        assert!(n > 0 && n <= 64 * 1024);
        assert_eq!(pending.filled(), before + n);
    }

    pending.finish(&mut pull).unwrap();
    let message = pull.poll_message().unwrap();
    let body = message.part_bytes(0).unwrap();
    assert_eq!(body.len(), declared);
    assert_eq!(&body[..prefix.len()], prefix);
    assert!(body[prefix.len()..].iter().all(|byte| *byte == b'!'));
    assert_eq!(pool.inner.lock().retained_bytes, 0);
}

#[tokio::test]
async fn unpooled_large_read_stops_growing_at_the_declared_size() {
    let declared = RECV_POOL_MAX_BUFFER_BYTES + RECV_POOL_MAX_BUFFER_BYTES / 2;
    let prefix = b"buffered prefix";
    let mut pull = declared_body(declared, prefix);
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut pending = PendingLargeRead::begin(&mut pull, &config, None)
        .unwrap()
        .unwrap();

    let mut reader = tokio::io::repeat(b'!').take((declared - prefix.len()) as u64);
    while !pending.complete() {
        pending.read(&mut reader).await.unwrap();
        let ReceiveBody::Growing(buf) = &pending.buf else {
            panic!("expected a growing receive buffer");
        };

        assert!(buf.capacity() <= declared);
        assert!(
            buf.capacity() <= (2 * buf.len()).max(prefix.len() + 64 * 1024),
            "{} bytes reserved for {} received",
            buf.capacity(),
            buf.len()
        );
    }

    let ReceiveBody::Growing(buf) = &pending.buf else {
        unreachable!()
    };
    assert_eq!(buf.capacity(), declared);
    pending.finish(&mut pull).unwrap();
    let body = pull.poll_message().unwrap().into_bytes().unwrap();
    assert_eq!(body.len(), declared);
    assert_eq!(&body[..prefix.len()], prefix);
    assert!(body[prefix.len()..].iter().all(|byte| *byte == b'!'));
}

#[tokio::test]
async fn unpooled_large_declaration_keeps_partial_read_bounded() {
    let declared = isize::MAX as usize;
    let (_, mut pull) = ready_push_pull_connections();

    let mut wire = vec![0x02];
    wire.extend_from_slice(&(declared as u64).to_be_bytes());
    pull.handle_input(Bytes::from(wire)).unwrap();

    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let pool = RecvBufPool::new();
    let mut pending = PendingLargeRead::begin(&mut pull, &config, Some(&pool))
        .unwrap()
        .unwrap();

    let mut reader = &b"partial body"[..];
    assert_eq!(pending.read(&mut reader).await.unwrap(), 12);
    assert_eq!(pending.target, declared);
    assert!(!pending.complete());

    let ReceiveBody::Growing(buf) = &pending.buf else {
        panic!("expected a growing receive buffer");
    };

    assert_eq!(buf.as_slice(), b"partial body");
    assert!(buf.capacity() <= 64 * 1024);
    assert_eq!(
        pending.read(&mut reader).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert!(pull.poll_message().is_none());
}

#[tokio::test]
async fn large_message_direct_read_preserves_buffered_prefix() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 632_558;

    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = (0..MSG_SIZE).map(|i| (i & 0xFF) as u8).collect::<Vec<_>>();
    push.send_message(&Message::single(Bytes::from(payload.clone())))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));
    let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

    pull.handle_input(wire.slice(..prefix_wire_bytes)).unwrap();
    let mut reader = ScriptedReader::new(
        wire.slice(prefix_wire_bytes..),
        [3, 1, 65_537, 8_191, 262_147],
    );
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
        .await
        .unwrap();

    let msg = pull.poll_message().expect("large message decoded");
    assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
    assert_eq!(reader.pos, reader.data.len());
}

#[tokio::test]
async fn read_stream_reuses_prefix_buffer_after_large_frame_consumes_it() {
    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = vec![0x5a; 1024 * 1024];
    push.send_message(&Message::single(Bytes::from(payload.clone())))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));

    let mut read = StreamRead::new(ReceiveProfile::Throughput, Some(RecvBufPool::new()));
    read.buffer.reserve(READ_BUF_MAX);
    read.buffer.extend_from_slice(&wire[..READ_BUF_MAX]);
    let original = read.buffer.as_ptr();
    let mut reader = ScriptedReader::new(wire.slice(READ_BUF_MAX..), [4093, 65537, 8191]);

    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();
    read.handle_input(READ_BUF_MAX, &mut pull, &config, &mut last_input)
        .unwrap();

    assert!(read.buffer.is_empty());
    assert!(read.buffer.capacity() >= READ_BUF_MAX);
    assert_eq!(
        read.buffer.as_ptr(),
        original,
        "released prefix allocation should be reused"
    );
    assert!(read.has_pending_body());

    while read.has_pending_body() {
        assert!(read.read(&mut reader).await.unwrap() > 0);
        read.finish_pending(&mut pull, &config).unwrap();
    }

    let message = pull.poll_message().expect("complete large frame");
    assert_eq!(message.part_bytes(0).unwrap().as_ref(), payload);
}

#[tokio::test]
async fn large_message_direct_read_preserves_fragmented_buffered_prefix() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 632_558;

    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = patterned_payload(MSG_SIZE, 42);
    push.send_message(&Message::single(Bytes::from(payload.clone())))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));
    let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

    pull.handle_input(wire.slice(..5)).unwrap();
    pull.handle_input(wire.slice(5..17)).unwrap();
    pull.handle_input(wire.slice(17..prefix_wire_bytes))
        .unwrap();

    let mut reader = ScriptedReader::new(
        wire.slice(prefix_wire_bytes..),
        [4, 3, 1, 65_537, 8_191, 262_147],
    );
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
        .await
        .unwrap();

    let msg = pull.poll_message().expect("large message decoded");
    assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
    assert_eq!(reader.pos, reader.data.len());
}

#[tokio::test]
async fn large_message_direct_read_preserves_many_chunk_buffered_prefix() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 632_558;

    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = patterned_payload(MSG_SIZE, 43);
    push.send_message(&Message::single(Bytes::from(payload.clone())))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));
    let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

    feed_input_in_chunks(
        &mut pull,
        &wire,
        prefix_wire_bytes,
        [4096, 8192, 16_384, 32_768, 65_536, 131_072],
    );

    let mut reader = ScriptedReader::new(
        wire.slice(prefix_wire_bytes..),
        [4, 3, 1, 65_537, 8_191, 262_147],
    );
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
        .await
        .unwrap();

    let msg = pull.poll_message().expect("large message decoded");
    assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
    assert_eq!(reader.pos, reader.data.len());
}

#[tokio::test]
async fn large_message_direct_read_uses_uninitialized_spare_capacity() {
    const MSG_SIZE: usize = RECV_POOL_MAX_BUFFER_BYTES + 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 64;

    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = patterned_payload(MSG_SIZE, 45);
    push.send_message(&Message::single(Bytes::from(payload.clone())))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));
    let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

    pull.handle_input(wire.slice(..prefix_wire_bytes)).unwrap();
    let mut reader = UninitProbeReader {
        inner: ScriptedReader::new(wire.slice(prefix_wire_bytes..), [128, 4093, 65_537]),
    };
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
        .await
        .unwrap();

    let msg = pull.poll_message().expect("large message decoded");
    assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
}

#[tokio::test]
async fn large_message_direct_read_returns_unexpected_eof_on_short_payload() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 64;

    let (mut push, mut pull) = ready_push_pull_connections();
    let payload = patterned_payload(MSG_SIZE, 44);
    push.send_message(&Message::single(Bytes::from(payload)))
        .unwrap();
    let wire = Bytes::from(drain_transmit(&mut push));
    let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

    pull.handle_input(wire.slice(..prefix_wire_bytes)).unwrap();
    let short_end = prefix_wire_bytes + 1024;
    let mut reader = ScriptedReader::new(wire.slice(prefix_wire_bytes..short_end), [128]);
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    let err = handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
        .await
        .expect_err("short payload must fail");

    assert!(matches!(
        err,
        Error::Io(ref e) if e.kind() == io::ErrorKind::UnexpectedEof
    ));
}

#[tokio::test]
async fn large_message_direct_read_preserves_repeated_payloads() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_PAYLOAD_BYTES: usize = 632_558;

    let (mut push, mut pull) = ready_push_pull_connections();
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    for seq in 0..2 {
        let payload = patterned_payload(MSG_SIZE, seq);
        push.send_message(&Message::single(Bytes::from(payload.clone())))
            .unwrap();
        let wire = Bytes::from(drain_transmit(&mut push));
        let prefix_wire_bytes = 9 + PREFIX_PAYLOAD_BYTES;

        pull.handle_input(wire.slice(..prefix_wire_bytes)).unwrap();
        let mut reader = ScriptedReader::new(
            wire.slice(prefix_wire_bytes..),
            [3, 1, 65_537, 8_191, 262_147],
        );
        handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
            .await
            .unwrap();

        let msg = pull.poll_message().expect("large message decoded");
        assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
    }
}

#[tokio::test]
async fn large_message_direct_read_small_payload_smoke() {
    const MSG_SIZE: usize = 8 * 1024;
    const PREFIX_CASES: &[usize] = &[0, 4, 4097, MSG_SIZE];

    let (mut push, mut pull) = ready_push_pull_connections();
    let config = PeerDriverConfig {
        large_message_threshold: 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    for (seq, &prefix_payload_bytes) in PREFIX_CASES.iter().enumerate() {
        let payload = patterned_payload(MSG_SIZE, seq as u64);
        push.send_message(&Message::single(Bytes::from(payload.clone())))
            .unwrap();
        let wire = Bytes::from(drain_transmit(&mut push));
        let prefix_wire_bytes = 9 + prefix_payload_bytes;

        feed_fragmented_input(&mut pull, &wire, prefix_wire_bytes);
        let mut reader = ScriptedReader::new(wire.slice(prefix_wire_bytes..), [1, 7, 31, 257]);
        handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
            .await
            .unwrap();

        let msg = pull.poll_message().expect("large message decoded");
        assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
        assert_eq!(reader.pos, reader.data.len());
    }
}

#[tokio::test]
async fn large_message_direct_read_survives_prefix_boundary_matrix() {
    const MSG_SIZE: usize = 1024 * 1024;
    const PREFIX_CASES: &[usize] = &[
        0,
        1,
        4,
        8,
        9,
        17,
        255,
        256,
        4095,
        4096,
        65_535,
        65_536,
        128 * 1024 - 4,
        128 * 1024,
        128 * 1024 + 4,
        632_554,
        632_558,
        632_562,
        MSG_SIZE - 1,
        MSG_SIZE,
    ];

    let (mut push, mut pull) = ready_push_pull_connections();
    let config = PeerDriverConfig {
        large_message_threshold: 128 * 1024,
        ..PeerDriverConfig::default()
    };
    let mut last_input = Instant::now();

    for (seq, &prefix_payload_bytes) in PREFIX_CASES.iter().enumerate() {
        let payload = patterned_payload(MSG_SIZE, seq as u64);
        push.send_message(&Message::single(Bytes::from(payload.clone())))
            .unwrap();
        let wire = Bytes::from(drain_transmit(&mut push));
        let prefix_wire_bytes = 9 + prefix_payload_bytes;

        feed_fragmented_input(&mut pull, &wire, prefix_wire_bytes);
        let mut reader = ScriptedReader::new(
            wire.slice(prefix_wire_bytes..),
            [1 + (seq % 7), 3, 31, 4093, 65_537, 131_071, 262_147],
        );

        handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
            .await
            .unwrap();

        let msg = pull.poll_message().expect("large message decoded");
        assert_eq!(msg.part_bytes(0).unwrap().as_ref(), payload.as_slice());
        assert_eq!(reader.pos, reader.data.len());
    }
}

#[tokio::test]
async fn large_message_direct_read_matches_mixed_chunked_wire_reference() {
    const CASES: u64 = 24;

    for case in 0..CASES {
        let mut seed = 0x5151_F00D_ABCD_1234 ^ case;
        let (mut push, mut pull) = ready_push_pull_connections();
        let expected = queue_random_payloads(&mut push, &mut seed, case);
        let wire = Bytes::from(drain_transmit(&mut push));
        let config = PeerDriverConfig {
            large_message_threshold: 128 * 1024,
            ..PeerDriverConfig::default()
        };
        let mut last_input = Instant::now();
        let mut cursor = 0usize;
        let mut got = Vec::new();

        // Alternate codec input chunks with direct large-body reads.
        while cursor < wire.len() {
            let end = cursor
                .saturating_add(random_chunk_len(&mut seed))
                .min(wire.len());
            pull.handle_input(wire.slice(cursor..end)).unwrap();
            cursor = end;

            let mut reader = ScriptedReader::new(wire.slice(cursor..), random_read_caps(&mut seed));
            handle_large_messages_test(&mut pull, &mut reader, &config, &mut last_input)
                .await
                .unwrap();
            cursor += reader.pos;

            while let Some(msg) = pull.poll_message() {
                got.push(msg.part_bytes(0).unwrap().to_vec());
            }
        }

        while let Some(msg) = pull.poll_message() {
            got.push(msg.part_bytes(0).unwrap().to_vec());
        }

        assert_eq!(got, expected, "case={case}");
    }
}

/// Queue 18 patterned messages of random sizes around the large-message
/// threshold. Returns their payloads in order.
fn queue_random_payloads(push: &mut Connection, seed: &mut u64, case: u64) -> Vec<Vec<u8>> {
    const LENGTHS: &[usize] = &[
        16,
        255,
        256,
        4095,
        4096,
        65_536,
        128 * 1024 + 1,
        632_558,
        1024 * 1024,
    ];

    let mut expected = Vec::new();
    for seq in 0..18u64 {
        let len = LENGTHS[next_random(seed) % LENGTHS.len()];
        let payload = patterned_payload(len, (case << 8) | seq);
        push.send_message(&Message::single(Bytes::from(payload.clone())))
            .unwrap();
        expected.push(payload);
    }

    expected
}

/// Codec input chunk sizes that split frame headers and bodies at edges.
fn random_chunk_len(seed: &mut u64) -> usize {
    match next_random(seed) % 10 {
        0 => 1,
        1 => 2,
        2 => 9,
        3 => 17,
        4 => 4096,
        5 => 65_536,
        6 => 128 * 1024,
        7 => 128 * 1024 + 4,
        8 => 9 + 632_558,
        _ => (next_random(seed) % (128 * 1024)) + 1,
    }
}

fn random_read_caps(seed: &mut u64) -> [usize; 6] {
    [
        1 + (next_random(seed) % 7),
        31,
        4093,
        65_537,
        131_071,
        262_147,
    ]
}
