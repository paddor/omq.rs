"""_ShadowSocket, Socket.shadow(), and Context.shadow() tests."""

import asyncio
import threading
import time

import pyomq as zmq
import pyomq.asyncio as zmq_async
import pytest

# ── Context.shadow ──────────────────────────────────────────────────


def test_context_shadow_shares_native():
    ctx = zmq.Context()
    try:
        shadow = zmq.Context.shadow(ctx)
        assert shadow is not ctx
        assert shadow._ctx is ctx._ctx
    finally:
        shadow.term()
        ctx.term()


def test_context_shadow_creates_sockets():
    ctx = zmq.Context()
    try:
        shadow = zmq.Context.shadow(ctx)
        sock = shadow.socket(zmq.PUSH)
        assert sock.socket_type == zmq.PUSH
        sock.close()
    finally:
        shadow.term()
        ctx.term()


def test_context_shadow_term_does_not_destroy_original():
    ctx = zmq.Context()
    shadow = zmq.Context.shadow(ctx)
    shadow.term()
    assert shadow.closed
    sock = ctx.socket(zmq.PUSH)
    sock.close()
    ctx.term()


def test_context_shadow_int_uses_instance():
    shadow = zmq.Context.shadow(0)
    assert shadow._ctx is zmq.Context.instance()._ctx
    shadow.term()


@pytest.mark.asyncio
async def test_context_shadow_async_creates_sync_native_socket(inproc_endpoint):
    ctx = zmq_async.Context()
    shadow = zmq.Context.shadow(ctx)
    pull = shadow.socket(zmq.PULL)
    push = ctx.socket(zmq.PUSH)
    try:
        assert type(shadow) is zmq.Context
        assert type(shadow._ctx) is zmq._native.Context
        assert shadow._ctx_id == ctx._ctx_id
        assert type(pull) is zmq.Socket
        assert type(pull._sock) is zmq._native.Socket

        pull.setsockopt(zmq.RCVTIMEO, 1000)
        pull.bind(inproc_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        await push.send(b"hello")
        assert pull.recv() == b"hello"
    finally:
        pull.close()
        push.close()
        shadow.term()
        ctx.term()


@pytest.mark.asyncio
async def test_async_context_shadow_sync_creates_async_native_socket(inproc_endpoint):
    ctx = zmq.Context()
    shadow = zmq_async.Context.shadow(ctx)
    pull = shadow.socket(zmq.PULL)
    push = ctx.socket(zmq.PUSH)
    try:
        assert type(shadow) is zmq_async.Context
        assert type(shadow._ctx) is zmq._native.AsyncContext
        assert shadow._ctx_id == ctx._ctx_id
        assert type(pull) is zmq_async.Socket
        assert type(pull._sock) is zmq._native.AsyncSocket

        pull.bind(inproc_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        push.send(b"hello")
        assert await asyncio.wait_for(pull.recv(), timeout=1.0) == b"hello"
    finally:
        pull.close()
        push.close()
        shadow.term()
        ctx.term()


# ── Socket.shadow ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_shadow_of_sync_returns_self():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        result = zmq.Socket.shadow(sock)
        assert result is sock
    finally:
        sock.close()
        ctx.term()


@pytest.mark.asyncio
async def test_shadow_of_async_returns_shadow_socket(tcp_endpoint):
    ctx = zmq_async.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        sock.bind(tcp_endpoint)
        shadow = zmq.Socket.shadow(sock)
        assert shadow is not sock
        assert not shadow.closed
    finally:
        shadow.close()
        sock.close()


@pytest.mark.asyncio
async def test_shadow_recv(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        push.send(b"hello")

        shadow = zmq.Socket.shadow(pull)
        msg = shadow.recv()
        assert msg == b"hello"
    finally:
        shadow.close()
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_shadow_recv_multipart(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        push.send_multipart([b"a", b"b"])

        shadow = zmq.Socket.shadow(pull)
        parts = shadow.recv_multipart()
        assert parts == [b"a", b"b"]
    finally:
        shadow.close()
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_shadow_send(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        shadow = zmq.Socket.shadow(push)
        shadow.send(b"from-shadow")

        msg = await pull.recv()
        assert msg == b"from-shadow"
    finally:
        shadow.close()
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_shadow_getsockopt_setsockopt(tcp_endpoint):
    ctx = zmq_async.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        sock.bind(tcp_endpoint)
        shadow = zmq.Socket.shadow(sock)
        shadow.setsockopt(zmq.LINGER, 100)
        assert shadow.getsockopt(zmq.LINGER) == 100
    finally:
        shadow.close()
        sock.close()


@pytest.mark.asyncio
async def test_shadow_socket_type(tcp_endpoint):
    ctx = zmq_async.Context()
    sock = ctx.socket(zmq.PULL)
    try:
        sock.bind(tcp_endpoint)
        shadow = zmq.Socket.shadow(sock)
        assert shadow.socket_type == zmq.PULL
    finally:
        shadow.close()
        sock.close()


# NOBLOCK, RCVTIMEO and SNDTIMEO


@pytest.fixture
def shadow_pair(tcp_endpoint):
    """A bound PULL and PUSH without a peer, and their shadows."""
    ctx = zmq_async.Context()
    pull, push = ctx.socket(zmq.PULL), ctx.socket(zmq.PUSH)
    push.sndhwm = 2
    pull.bind(tcp_endpoint)
    push.bind(tcp_endpoint)
    yield zmq.Socket.shadow(pull), zmq.Socket.shadow(push)
    push.close(linger=0)
    pull.close(linger=0)


RECEIVES = {
    "recv": lambda sock, flags: sock.recv(flags),
    "recv_frame": lambda sock, flags: sock.recv(flags, copy=False),
    "recv_multipart": lambda sock, flags: sock.recv_multipart(flags),
    "recv_multipart_frames": lambda sock, flags: sock.recv_multipart(flags, copy=False),
}
SENDS = {
    "send": lambda sock, flags: sock.send(b"x", flags),
    "send_frame": lambda sock, flags: sock.send(b"x", flags, copy=False),
    "send_multipart": lambda sock, flags: sock.send_multipart([b"x", b"y"], flags),
}


def _raises_again(call, *args):
    """Run a call that must not block, without hanging the test run."""
    errors = []

    def run():
        try:
            while True:
                call(*args)
        except zmq.ZMQError as e:
            errors.append(e)

    started = time.monotonic()
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(10)
    assert errors, "the call blocks"
    assert isinstance(errors[0], zmq.Again)
    assert errors[0].errno == zmq.EAGAIN
    return time.monotonic() - started


@pytest.mark.parametrize("receive", RECEIVES.values(), ids=RECEIVES.keys())
def test_shadow_recv_does_not_wait_with_noblock(shadow_pair, receive):
    pull, _ = shadow_pair
    _raises_again(receive, pull, zmq.NOBLOCK)


@pytest.mark.parametrize("receive", RECEIVES.values(), ids=RECEIVES.keys())
def test_shadow_recv_waits_for_rcvtimeo(shadow_pair, receive):
    pull, _ = shadow_pair
    pull.setsockopt(zmq.RCVTIMEO, 100)
    assert _raises_again(receive, pull, 0) >= 0.1


@pytest.mark.parametrize("send", SENDS.values(), ids=SENDS.keys())
def test_shadow_send_does_not_wait_with_noblock(shadow_pair, send):
    _, push = shadow_pair
    _raises_again(send, push, zmq.NOBLOCK)


@pytest.mark.parametrize("send", SENDS.values(), ids=SENDS.keys())
def test_shadow_send_waits_for_sndtimeo(shadow_pair, send):
    _, push = shadow_pair
    push.setsockopt(zmq.SNDTIMEO, 100)
    assert _raises_again(send, push, 0) >= 0.1


def test_shadow_send_that_timed_out_is_not_sent(shadow_pair):
    _, push = shadow_pair
    sent = 0

    def send_next():
        nonlocal sent
        push.send(b"%d" % sent)
        sent += 1

    push.setsockopt(zmq.SNDTIMEO, 100)
    _raises_again(send_next)

    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.setsockopt(zmq.RCVTIMEO, 5000)
        pull.connect(push._async_socket.last_endpoint)
        push.setsockopt(zmq.SNDTIMEO, 5000)
        push.send(b"last")
        received = [pull.recv() for _ in range(sent + 1)]
        assert received == [b"%d" % number for number in range(sent)] + [b"last"]
    finally:
        pull.close()
        ctx.term()


@pytest.mark.parametrize("retried", ["final frame", "message"])
@pytest.mark.parametrize(
    "flags, timeout", [(zmq.NOBLOCK, -1), (0, 100)], ids=["noblock", "timeout"]
)
def test_shadow_again_never_splits_a_message(shadow_pair, flags, timeout, retried):
    _, push = shadow_pair
    # Without a limit the first frame does not wait for space.
    push.send(b"head", zmq.SNDMORE)
    push.send(b"body")
    push.setsockopt(zmq.SNDTIMEO, timeout)
    _raises_again(push.send, b"head", flags | zmq.SNDMORE)
    _raises_again(push.send_multipart, [b"head", b"body"], flags)
    push.setsockopt(zmq.SNDTIMEO, -1)
    push.send(b"head", zmq.SNDMORE)
    push.setsockopt(zmq.SNDTIMEO, timeout)
    _raises_again(push.send, b"body", flags)

    push.setsockopt(zmq.SNDTIMEO, -1)
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.setsockopt(zmq.RCVTIMEO, 5000)
        pull.connect(push._async_socket.last_endpoint)
        if retried == "message":
            push.send(b"head", zmq.SNDMORE)
        push.send(b"body")
        push.send(b"last")
        received = []
        while b"last" not in (received or [[]])[-1]:
            received.append(pull.recv_multipart())
        assert received[-1] == [b"last"]
        assert received[:-1] == [[b"head", b"body"]] * (len(received) - 1)
        assert len(received) > 2
    finally:
        pull.close()
        ctx.term()


def test_shadow_recv_takes_a_message_before_its_timeout(shadow_pair):
    pull, _ = shadow_pair
    pull.setsockopt(zmq.RCVTIMEO, 10_000)
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    try:
        push.connect(pull._async_socket.last_endpoint)
        sender = threading.Timer(0.05, push.send, (b"late",))
        sender.start()
        assert pull.recv() == b"late"
        sender.join()
        push.send(b"queued")
        assert pull.recv_multipart() == [b"queued"]
    finally:
        push.close()
        ctx.term()
