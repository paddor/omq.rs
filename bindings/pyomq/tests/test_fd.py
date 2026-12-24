"""The FD option of synchronous sockets: an event loop can wait on it."""

import select
import sys
import threading
import time

import pyomq as zmq
import pytest

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="there is no descriptor on Windows"
)


def _readable(fd, timeout=0.0):
    return bool(select.select([fd], [], [], timeout)[0])


def _cleared_by(read, fd):
    """Whether `read()` consumes the wake. A late one may still come."""
    for _ in range(100):
        read()
        if not _readable(fd):
            return True
        time.sleep(0.01)
    return False


@pytest.fixture(params=["tcp", "inproc"])
def push_pull(request):
    ctx = zmq.Context()
    push, pull = ctx.socket(zmq.PUSH), ctx.socket(zmq.PULL)
    for sock in (push, pull):
        sock.setsockopt(zmq.SNDHWM, 2)
        sock.setsockopt(zmq.RCVHWM, 2)
        sock.setsockopt(zmq.RCVTIMEO, 5000)
    if request.param == "tcp":
        pull.bind("tcp://127.0.0.1:0")
    else:
        pull.bind("inproc://fd")
    push.connect(pull.last_endpoint)
    yield push, pull
    push.close(linger=0)
    pull.close(linger=0)
    ctx.term()


def test_fd_reports_a_message_queued_before_it_was_read(push_pull):
    push, pull = push_pull
    push.send(b"queued")
    assert pull.poll(5000) == zmq.POLLIN

    fd = pull.getsockopt(zmq.FD)
    assert _readable(fd)
    assert pull.getsockopt(zmq.EVENTS) == zmq.POLLIN
    # As in libzmq, although the message is still there.
    assert _cleared_by(lambda: pull.getsockopt(zmq.EVENTS), fd)
    assert pull.poll(0) == zmq.POLLIN
    poller = zmq.Poller()
    poller.register(pull, zmq.POLLIN)
    assert poller.poll(0) == [(pull, zmq.POLLIN)]
    assert pull.recv(zmq.NOBLOCK) == b"queued"
    assert pull.getsockopt(zmq.EVENTS) == 0


def test_fd_reports_every_later_message(push_pull):
    push, pull = push_pull
    fd = pull.fileno()

    def try_recv():
        try:
            return pull.recv(zmq.NOBLOCK)
        except zmq.Again:
            return None

    for number in range(5):
        push.send(b"%d" % number)
        received = None
        while received is None:
            assert _readable(fd, 5)
            received = try_recv()
        assert received == b"%d" % number
        assert _cleared_by(try_recv, fd)
    assert pull.fileno() == fd


def _fill(push, fd, blocked_by):
    """Send until the socket stays blocked. Return the number of messages."""
    payload = bytes(256 * 1024)
    sent = 0
    while True:
        try:
            push.send(payload, zmq.NOBLOCK)
            sent += 1
        except zmq.Again:
            # Queued messages may still move on. The descriptor reports that.
            if _readable(fd, 0.2):
                continue
            if blocked_by == "events" and push.getsockopt(zmq.EVENTS):
                continue
            return sent


@pytest.mark.parametrize("blocked_by", ["send", "events"])
def test_fd_reports_that_a_blocked_send_can_proceed(push_pull, blocked_by):
    push, pull = push_pull
    fd = push.getsockopt(zmq.FD)
    assert push.poll(5000, zmq.POLLOUT) == zmq.POLLOUT
    assert push.getsockopt(zmq.EVENTS) == zmq.POLLOUT

    for _ in range(_fill(push, fd, blocked_by)):
        pull.recv()
    assert _readable(fd, 5)
    assert push.getsockopt(zmq.EVENTS) == zmq.POLLOUT
    assert _cleared_by(lambda: push.getsockopt(zmq.EVENTS), fd)
    assert push.poll(0, zmq.POLLOUT) == zmq.POLLOUT
    push.send(b"more", zmq.NOBLOCK)


def _pair(first, second):
    """Two inproc sockets with an HWM of 1. The second one is bound."""
    ctx = zmq.Context()
    socks = ctx.socket(first), ctx.socket(second)
    for sock in socks:
        sock.setsockopt(zmq.SNDHWM, 1)
        sock.setsockopt(zmq.RCVHWM, 1)
        sock.setsockopt(zmq.LINGER, 0)
    socks[1].bind("inproc://fd-pair")
    socks[0].connect("inproc://fd-pair")
    return ctx, *socks


def _try_send(sock, payload=b"x"):
    try:
        sock.send(payload, zmq.NOBLOCK)
    except zmq.Again:
        return False
    return True


@pytest.fixture
def full_dealer():
    """A DEALER that cannot send, its peer, and its descriptor."""
    ctx, dealer, peer = _pair(zmq.DEALER, zmq.DEALER)
    fd = dealer.getsockopt(zmq.FD)
    _fill(dealer, fd, "send")
    assert _cleared_by(lambda: dealer.getsockopt(zmq.EVENTS), fd)
    yield dealer, peer, fd
    dealer.close()
    peer.close()
    ctx.term()


def test_fd_does_not_repeat_an_unread_message_to_a_blocked_sender(full_dealer):
    dealer, peer, fd = full_dealer
    peer.send(b"unread")
    assert _readable(fd, 5)
    assert _cleared_by(lambda: _try_send(dealer), fd)
    assert dealer.getsockopt(zmq.EVENTS) == zmq.POLLIN


def test_blocked_send_leaves_the_wake_of_a_message(full_dealer):
    dealer, peer, fd = full_dealer
    peer.send(b"unread")
    assert _readable(fd, 5)
    assert not _try_send(dealer)
    assert _readable(fd), "nothing tells the receiver about the message"
    assert dealer.recv(zmq.NOBLOCK) == b"unread"


def test_blocked_send_leaves_messages_to_a_waiting_receiver(full_dealer):
    dealer, peer, _ = full_dealer
    received = threading.Semaphore(0)
    messages = 200

    def receive():
        for _ in range(messages):
            dealer.recv()
            received.release()

    receiver = threading.Thread(target=receive, daemon=True)
    receiver.start()
    for _ in range(messages):
        peer.send(b"x")
        deadline = time.monotonic() + 5
        while not received.acquire(blocking=False):
            assert not _try_send(dealer)
            assert time.monotonic() < deadline, "recv() sleeps with its message"
    receiver.join(5)
    assert not receiver.is_alive()


@pytest.mark.parametrize("transport", ["tcp", "inproc"])
def test_options_set_after_fd_was_read_still_count(transport):
    ctx = zmq.Context()
    router, dealer = ctx.socket(zmq.ROUTER), ctx.socket(zmq.DEALER)
    try:
        fd = dealer.getsockopt(zmq.FD)
        dealer.setsockopt(zmq.IDENTITY, b"me")
        router.setsockopt(zmq.RCVTIMEO, 5000)
        router.bind("inproc://fd" if transport == "inproc" else "tcp://127.0.0.1:0")
        dealer.connect(router.last_endpoint)
        dealer.send(b"hello")
        assert router.recv_multipart() == [b"me", b"hello"]

        # The descriptor follows the socket that connect() built.
        assert dealer.getsockopt(zmq.FD) == fd
        assert _cleared_by(lambda: dealer.getsockopt(zmq.EVENTS), fd)
        router.send_multipart([b"me", b"welcome"])
        assert _readable(fd, 5)
        assert dealer.recv(zmq.NOBLOCK) == b"welcome"
    finally:
        dealer.close(linger=0)
        router.close(linger=0)
        ctx.term()


def test_fd_wakes_a_blocked_sender_every_time(push_pull):
    push, pull = push_pull
    fd = push.getsockopt(zmq.FD)
    messages = 5000

    def receive():
        for _ in range(messages):
            pull.recv()

    receiver = threading.Thread(target=receive, daemon=True)
    receiver.start()
    for _ in range(messages):
        while True:
            try:
                push.send(b"x", zmq.NOBLOCK)
                break
            except zmq.Again:
                assert _readable(fd, 5), "slept although a send can proceed"
    receiver.join(5)
    assert not receiver.is_alive()


def test_fd_reports_the_first_peer_of_a_bound_sender():
    ctx = zmq.Context()
    push, pull = ctx.socket(zmq.PUSH), ctx.socket(zmq.PULL)
    try:
        push.bind("tcp://127.0.0.1:0")
        fd = push.getsockopt(zmq.FD)
        assert not _readable(fd)
        pull.connect(push.last_endpoint)
        assert _readable(fd, 5)
        assert push.getsockopt(zmq.EVENTS) == zmq.POLLOUT
    finally:
        push.close(linger=0)
        pull.close(linger=0)
        ctx.term()
