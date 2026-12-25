"""ZMQStream (tornado IOLoop integration) tests."""

import asyncio
import sys
import time

import pytest

tornado = pytest.importorskip("tornado")

import pyomq as zmq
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
@pytest.mark.parametrize("stop", ["stop_on_recv", "close"])
async def test_zmqstream_stopped_by_its_callback_loses_no_message(stop):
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
            getattr(stream, stop)()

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
