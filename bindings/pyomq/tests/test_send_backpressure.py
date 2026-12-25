"""Send backpressure: async send waits (not spins) when HWM full."""

import asyncio
import time

import pyomq
import pyomq.asyncio as zmq_async
import pytest


@pytest.mark.asyncio
async def test_async_send_completes_after_drain(tcp_endpoint):
    """Fill the send HWM, start an async send, drain consumer, verify it completes."""
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        push.setsockopt(pyomq.SNDHWM, 2)
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        await asyncio.sleep(0.1)

        await push.send(b"1")
        await push.send(b"2")

        send_task = asyncio.ensure_future(push.send(b"3"))

        await asyncio.sleep(0.05)

        msg1 = await pull.recv()
        assert msg1 == b"1"

        msg3 = await asyncio.wait_for(send_task, timeout=5.0)
    finally:
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_async_send_does_not_block_event_loop(tcp_endpoint):
    """Other coroutines run while send waits for HWM space."""
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        push.setsockopt(pyomq.SNDHWM, 1)
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        await asyncio.sleep(0.1)

        await push.send(b"fill")

        canary = []

        async def background():
            canary.append(True)

        send_task = asyncio.ensure_future(push.send(b"blocked"))
        bg_task = asyncio.ensure_future(background())

        await asyncio.sleep(0.05)
        assert len(canary) == 1

        await pull.recv()
        await asyncio.wait_for(send_task, timeout=5.0)
        await bg_task
    finally:
        push.close()
        pull.close()


def test_sync_sndtimeo_raises_again(tcp_endpoint):
    """SNDTIMEO causes Again when send pipeline is full and timeout elapses."""
    ctx = pyomq.Context()
    push = ctx.socket(pyomq.PUSH)
    try:
        push.setsockopt(pyomq.SNDHWM, 1)
        push.setsockopt(pyomq.SNDTIMEO, 200)
        push.bind(tcp_endpoint)

        with pytest.raises(pyomq.Again):
            for _ in range(1000):
                push.send(b"x")
    finally:
        push.close()
        ctx.term()


@pytest.mark.parametrize("mandatory", [False, True])
def test_router_full_destination_policy(inproc_endpoint, mandatory):
    ctx = pyomq.Context()
    router = ctx.socket(pyomq.ROUTER)
    slow = ctx.socket(pyomq.DEALER)
    fast = ctx.socket(pyomq.DEALER)
    try:
        router.sndhwm = 1
        router.sndtimeo = 2000
        router.rcvtimeo = 2000
        router.router_mandatory = int(mandatory)
        slow.identity = b"slow"
        slow.rcvhwm = 1
        slow.rcvtimeo = 2000
        fast.identity = b"fast"
        fast.rcvtimeo = 2000
        router.bind(inproc_endpoint)
        for peer in (slow, fast):
            peer.connect(inproc_endpoint)
            peer.send(b"ready")
            assert router.recv_multipart() == [peer.identity, b"ready"]

        message = [b"slow", b"header", b"body"]
        accepted = 0
        started = time.monotonic()
        for _ in range(64):
            try:
                router.send_multipart(message, pyomq.DONTWAIT)
            except pyomq.Again:
                assert mandatory
                break
            accepted += 1
        assert time.monotonic() - started < 1, "DONTWAIT must ignore SNDTIMEO"
        router.sndtimeo = 50
        if mandatory:
            assert 0 < accepted < 64
            with pytest.raises(pyomq.Again):
                router.send_multipart(message)
        else:
            assert accepted == 64
            router.send_multipart(message)

        router.send_multipart([b"fast", b"available"])
        assert fast.recv() == b"available"
        drained = 0
        while True:
            try:
                assert slow.recv_multipart(pyomq.DONTWAIT) == [b"header", b"body"]
                drained += 1
            except pyomq.Again:
                break
        assert 0 < drained < 64
        if mandatory:
            assert drained == accepted
        router.send_multipart([b"slow", b"after"])
        assert slow.recv_multipart() == [b"after"]
    finally:
        router.close()
        slow.close()
        fast.close()
        ctx.term()


# Multipart messages sent frame by frame


def _connected_pull(ctx, endpoint):
    pull = ctx.socket(pyomq.PULL)
    pull.setsockopt(pyomq.RCVTIMEO, 5000)
    pull.connect(endpoint)
    return pull


def _send_when_ready(sock, frame, flags=0):
    """Send one frame, retrying only this frame after Again."""
    deadline = time.monotonic() + 5
    while True:
        try:
            return sock.send(frame, flags | pyomq.NOBLOCK)
        except pyomq.Again:
            assert time.monotonic() < deadline, "never ready to send"
            time.sleep(0.001)


@pytest.mark.parametrize(
    "flags, timeout", [(pyomq.NOBLOCK, -1), (0, 50)], ids=["noblock", "timeout"]
)
def test_again_comes_at_the_first_frame(tcp_endpoint, flags, timeout):
    ctx = pyomq.Context()
    push = ctx.socket(pyomq.PUSH)
    try:
        push.setsockopt(pyomq.SNDTIMEO, timeout)
        push.bind(tcp_endpoint)
        with pytest.raises(pyomq.Again):
            push.send(b"head", flags | pyomq.SNDMORE)

        with _connected_pull(ctx, push.last_endpoint) as pull:
            _send_when_ready(push, b"head", pyomq.SNDMORE)
            _send_when_ready(push, b"body")
            assert pull.recv_multipart() == [b"head", b"body"]
    finally:
        push.close(linger=0)
        ctx.term()


@pytest.mark.parametrize("retried", ["final frame", "message"])
@pytest.mark.parametrize("timeout", [-1, 50], ids=["noblock", "timeout"])
def test_again_at_the_final_frame_loses_no_frame(tcp_endpoint, retried, timeout):
    ctx = pyomq.Context()
    push = ctx.socket(pyomq.PUSH)
    try:
        push.setsockopt(pyomq.SNDTIMEO, timeout)
        push.bind(tcp_endpoint)
        with _connected_pull(ctx, push.last_endpoint):
            _send_when_ready(push, b"head", pyomq.SNDMORE)
        # The only peer leaves between the two frames.
        deadline = time.monotonic() + 5
        while push.poll(0, pyomq.POLLOUT):
            assert time.monotonic() < deadline, "writable without a peer"
            time.sleep(0.001)
        with pytest.raises(pyomq.Again):
            push.send(b"body", pyomq.NOBLOCK if timeout < 0 else 0)

        with _connected_pull(ctx, push.last_endpoint) as pull:
            if retried == "message":
                _send_when_ready(push, b"head", pyomq.SNDMORE)
            _send_when_ready(push, b"body")
            _send_when_ready(push, b"next")
            assert pull.recv_multipart() == [b"head", b"body"]
            assert pull.recv_multipart() == [b"next"]
    finally:
        push.close(linger=0)
        ctx.term()


def test_blocked_request_keeps_its_first_frame(tcp_endpoint):
    ctx = pyomq.Context()
    req, rep = ctx.socket(pyomq.REQ), ctx.socket(pyomq.REP)
    try:
        req.bind(tcp_endpoint)
        rep.setsockopt(pyomq.RCVTIMEO, 5000)
        req.send(b"head", pyomq.SNDMORE | pyomq.NOBLOCK)
        with pytest.raises(pyomq.Again):
            req.send(b"body", pyomq.NOBLOCK)

        rep.connect(req.last_endpoint)
        _send_when_ready(req, b"body")
        assert rep.recv_multipart() == [b"head", b"body"]
        # Still a wrong state, not Again.
        req.send(b"head", pyomq.SNDMORE | pyomq.NOBLOCK)
        with pytest.raises(pyomq.ZMQError) as error:
            req.send(b"body", pyomq.NOBLOCK)
        assert not isinstance(error.value, pyomq.Again)
    finally:
        req.close(linger=0)
        rep.close(linger=0)
        ctx.term()
