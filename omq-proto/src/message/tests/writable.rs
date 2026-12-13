use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;

use super::ownership::body_representations;
use crate::PayloadPool;
use crate::message::{Message, Payload, PayloadOwner};

struct CountedOwner {
    bytes: Vec<u8>,
    writable: bool,
    releases: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for CountedOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl PayloadOwner for CountedOwner {
    fn release(self: Arc<Self>) {
        self.releases.fetch_add(1, Ordering::Relaxed);
    }

    fn bytes_mut(&mut self) -> Option<&mut [u8]> {
        self.writable.then_some(&mut self.bytes[..])
    }
}

fn counted_owner(writable: bool) -> (Arc<CountedOwner>, Arc<AtomicUsize>) {
    let releases = Arc::new(AtomicUsize::new(0));
    let owner = Arc::new(CountedOwner {
        bytes: vec![1; 256],
        writable,
        releases: Arc::clone(&releases),
    });

    (owner, releases)
}

#[test]
fn into_payloads_yields_the_parts_of_iter() {
    for message in body_representations() {
        let expected: Vec<Bytes> = message.iter().collect();
        let payloads = message.into_payloads();
        assert_eq!(payloads.len(), expected.len());

        let parts: Vec<Payload> = payloads.collect();
        let parts: Vec<&[u8]> = parts.iter().map(Payload::as_slice).collect();
        let expected: Vec<&[u8]> = expected.iter().map(|part| &part[..]).collect();
        assert_eq!(parts, expected);
    }
}

#[test]
fn unique_heap_parts_open_for_writing_in_place() {
    let message = Message::multipart([vec![1u8; 128], vec![2u8; 256]]);
    let allocations: Vec<*const u8> = message.iter().map(|part| part.as_ptr()).collect();

    for (payload, allocation) in message.into_payloads().zip(allocations) {
        let mut body = payload.try_into_mut().unwrap();
        assert_eq!(body.as_ptr(), allocation);

        body[0] = 9;
        assert_eq!(Payload::from(body).as_slice()[0], 9);
    }
}

#[test]
fn shared_and_static_bytes_stay_read_only() {
    let payload = Payload::from(vec![1u8; 128]);
    let clone = payload.clone();
    let payload = payload.try_into_mut().unwrap_err();
    drop(clone);
    assert!(payload.try_into_mut().is_ok());

    let mut buffer = Bytes::from(vec![3u8; 256]);
    let slice = Payload::from_bytes(buffer.split_to(128));
    assert!(slice.try_into_mut().is_err());

    assert!(Payload::from_static(&[5; 128]).try_into_mut().is_err());
}

#[test]
fn inline_and_empty_payloads_open_for_writing() {
    let mut inline = Payload::from_slice(b"inline").try_into_mut().unwrap();
    inline[0] = b'I';
    assert_eq!(Payload::from(inline).as_slice(), b"Inline");

    let empty = Payload::new().try_into_mut().unwrap();
    assert!(empty.is_empty());
    assert!(Payload::from(empty).is_empty());
}

#[test]
fn the_last_reference_to_a_writable_owner_opens_its_prefix() {
    let (owner, releases) = counted_owner(true);
    let payload = Payload::from_shared_owner_prefix(Arc::clone(&owner), 100);
    let payload = payload.try_into_mut().unwrap_err();
    drop(owner);

    let mut body = payload.try_into_mut().unwrap();
    assert_eq!(body.len(), 100);
    body[99] = 2;

    let payload = Payload::from(body);
    assert_eq!(payload.as_slice()[99], 2);
    assert_eq!(releases.load(Ordering::Relaxed), 0);

    drop(payload);
    assert_eq!(releases.load(Ordering::Relaxed), 1);
}

#[test]
fn an_owner_that_refuses_writes_stays_read_only() {
    let (owner, releases) = counted_owner(false);
    let payload = Payload::from_shared_owner(owner)
        .try_into_mut()
        .unwrap_err();
    assert_eq!(payload.len(), 256);

    drop(payload);
    assert_eq!(releases.load(Ordering::Relaxed), 1);
}

#[test]
fn a_pooled_payload_opens_for_writing_and_returns_its_slot() {
    let pool = PayloadPool::new([(1024, 1)]).unwrap();
    let message = pool.message(512, |body| body.fill(7)).unwrap();
    assert_eq!(pool.available(), 0);

    let mut body = message
        .into_payloads()
        .next()
        .unwrap()
        .try_into_mut()
        .unwrap();
    assert_eq!(body.len(), 512);
    body[0] = 8;
    assert_eq!(body[..2], [8, 7]);

    drop(body);
    assert_eq!(pool.available(), 1);
}
