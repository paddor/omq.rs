"""ZMQStream (tornado IOLoop integration) tests."""

import asyncio
import sys
import time
from typing import cast

import pytest

tornado = pytest.importorskip("tornado")

import pyomq as zmq
import pyomq.asyncio as zmq_async
from pyomq.zmqstream import ZMQStream


def test_zmqstream_on_recv_callback(tcp_endpoint):
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        stream = ZMQStream(pull)
        received = []
        stream.on_recv(lambda msg: received.append(msg))

        push.send(b"hello")
        time.sleep(0.2)
        stream.flush()

        assert len(received) >= 1
        assert received[0] == [b"hello"]
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


def test_zmqstream_stop_on_recv(tcp_endpoint):
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        stream = ZMQStream(pull)
        received = []
        stream.on_recv(lambda msg: received.append(msg))
        stream.stop_on_recv()

        push.send(b"ignored")
        time.sleep(0.1)
        stream.flush()

        assert len(received) == 0
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


def test_zmqstream_send_forwards(tcp_endpoint):
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        stream = ZMQStream(push)
        stream.send(b"via-stream")

        msg = pull.recv()
        assert msg == b"via-stream"
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


def test_zmqstream_send_multipart_forwards(tcp_endpoint):
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        stream = ZMQStream(push)
        stream.send_multipart([b"a", b"b", b"c"])

        parts = pull.recv_multipart()
        assert parts == [b"a", b"b", b"c"]
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


def test_zmqstream_closed_is_property():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        stream = ZMQStream(sock)
        assert stream.closed is False
        stream.close()
        assert stream.closed is True
        assert sock.closed
    finally:
        sock.close()
        ctx.term()


def test_zmqstream_setsockopt_getsockopt():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        stream = ZMQStream(sock)
        stream.setsockopt(zmq.LINGER, 500)
        assert stream.getsockopt(zmq.LINGER) == 500
    finally:
        stream.close()
        sock.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_receives_from_the_event_loop(tcp_endpoint):
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        push.send(b"before the stream")
        assert pull.poll(5000) == zmq.POLLIN

        stream = ZMQStream(pull)
        received = asyncio.Queue()
        stream.on_recv(received.put_nowait)
        for payload in [b"before the stream", b"first", b"second"]:
            assert await asyncio.wait_for(received.get(), timeout=5) == [payload]
            push.send(b"first" if payload != b"first" else b"second")
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_stopped_by_its_callback_loses_no_message():
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind("inproc://stream")
        pull.setsockopt(zmq.RCVTIMEO, 5000)
        push.connect("inproc://stream")
        for payload in [b"0", b"1", b"2"]:
            push.send(payload)

        stream = ZMQStream(pull)
        received = asyncio.Queue()

        def receive_one(msg):
            received.put_nowait(msg)
            stream.stop_on_recv()

        stream.on_recv(receive_one)
        assert await asyncio.wait_for(received.get(), timeout=5) == [b"0"]
        await asyncio.sleep(0)
        assert received.empty()
        assert [pull.recv(), pull.recv()] == [b"1", b"2"]
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_on_a_shadow_hands_out_an_earlier_message(tcp_endpoint):
    ctx, async_ctx = zmq.Context(), zmq_async.Context()
    push, pull = ctx.socket(zmq.PUSH), async_ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        push.send(b"earlier")
        assert await pull.poll(5000) == zmq.POLLIN

        # The descriptor signals only what comes after it was read.
        stream = ZMQStream(cast(zmq.Socket, zmq.Socket.shadow(pull)))
        received = asyncio.Queue()
        stream.on_recv(received.put_nowait)
        assert await asyncio.wait_for(received.get(), timeout=5) == [b"earlier"]
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_continues_after_a_stop():
    ctx = zmq.Context()
    push, pull = ctx.socket(zmq.PUSH), ctx.socket(zmq.PULL)
    stream = ZMQStream(pull)
    try:
        pull.bind("inproc://stream")
        push.connect("inproc://stream")
        received = asyncio.Queue()

        def receive_one(msg):
            received.put_nowait(msg)
            stream.stop_on_recv()

        payloads = [b"0", b"1", b"2"]
        for payload in payloads:
            push.send(payload)
        for payload in payloads:
            stream.on_recv(receive_one)
            assert await asyncio.wait_for(received.get(), timeout=5) == [payload]
    finally:
        stream.close()
        push.close()
        pull.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_options_set_after_on_recv_still_count(tcp_endpoint):
    ctx = zmq.Context()
    router, dealer = ctx.socket(zmq.ROUTER), ctx.socket(zmq.DEALER)
    stream = ZMQStream(dealer)
    try:
        router.setsockopt(zmq.RCVTIMEO, 5000)
        router.bind(tcp_endpoint)
        received = asyncio.Queue()
        stream.on_recv(received.put_nowait)
        # Let the stream start.
        await asyncio.sleep(0.01)
        stream.setsockopt(zmq.IDENTITY, b"me")
        dealer.connect(router.last_endpoint)
        dealer.send(b"hello")
        assert router.recv_multipart() == [b"me", b"hello"]
        router.send_multipart([b"me", b"welcome"])
        assert await asyncio.wait_for(received.get(), timeout=5) == [b"welcome"]
    finally:
        stream.close()
        dealer.close()
        router.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_send_does_not_block_the_loop(tcp_endpoint):
    with zmq.Context() as ctx, ctx.socket(zmq.PULL) as pull:
        push = ctx.socket(zmq.PUSH)
        push.sndhwm = pull.rcvhwm = 1
        # Blocking would take this long, and then lose the message.
        push.sndtimeo = 5000
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        stream = ZMQStream(push)
        sent = []

        def on_send(msg, tracker):
            sent.append(bytes(msg[0])[:1])
            if sent[-1] == b"\x28":
                raise ValueError("the messages behind this one still go out")

        stream.on_send(on_send)
        body = bytearray(500_000)
        for number in range(50):
            body[0] = number
            stream.send(body)
        assert stream.sending()

        for number in range(50):
            while not pull.poll(0):
                await asyncio.sleep(0)
            assert pull.recv()[0] == number
        assert sent == [bytes([number]) for number in range(50)]
        assert not stream.sending()
        stream.close()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_zmqstream_goes_on_after_a_callback_raises():
    ctx = zmq.Context()
    push, pull = ctx.socket(zmq.PUSH), ctx.socket(zmq.PULL)
    stream = ZMQStream(pull)
    try:
        pull.bind("inproc://stream")
        push.connect("inproc://stream")
        received = asyncio.Queue()

        def receive(msg):
            received.put_nowait(msg)
            raise ValueError(msg)

        payloads = [b"0", b"1", b"2"]
        for payload in payloads:
            push.send(payload)
        stream.on_recv(receive)
        for payload in payloads:
            assert await asyncio.wait_for(received.get(), timeout=5) == [payload]
    finally:
        stream.close()
        push.close()
        ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_on_recv_while_the_stream_waits_to_send():
    with zmq.Context() as ctx, ctx.socket(zmq.PAIR) as peer:
        sock = ctx.socket(zmq.PAIR)
        peer.linger = sock.linger = 0
        sock.sndhwm = peer.rcvhwm = 1
        peer.bind("inproc://stream")
        sock.connect("inproc://stream")
        stream = ZMQStream(sock)
        while not stream.sending():
            stream.send(b"fill")
            # The connection may still take a message off the queue.
            await asyncio.sleep(0.05)

        # The stream sees this one come and has nobody to give it to.
        peer.send(b"early")
        await asyncio.sleep(0.05)
        received = asyncio.Queue()
        stream.on_recv(received.put_nowait)
        assert await asyncio.wait_for(received.get(), timeout=5) == [b"early"]

        with pytest.raises(TypeError):
            stream.send(cast(bytes, 3))
        stream.close()


@pytest.mark.skipif(sys.platform == "win32", reason="no descriptor on Windows")
@pytest.mark.asyncio
async def test_the_loop_runs_while_messages_keep_coming():
    with zmq.Context() as ctx, ctx.socket(zmq.PUSH) as push:
        pull = ctx.socket(zmq.PULL)
        pull.bind("inproc://stream")
        push.connect("inproc://stream")
        stream = ZMQStream(pull)
        received = 0
        stopped = asyncio.Event()

        def receive(msg):
            nonlocal received
            received += 1
            # There is always one more, unless the loop never gets its turn.
            if not stopped.is_set() and received < 200_000:
                push.send(msg[0])

        stream.on_recv(receive)
        push.send(b"0")
        push.send(b"1")
        while not received:
            await asyncio.sleep(0)
        stopped.set()
        while pull.poll(0):
            await asyncio.sleep(0)
        assert received < 200_000
        stream.close()
