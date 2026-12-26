"""NOBLOCK, RCVTIMEO and SNDTIMEO of asyncio sockets, as in pyzmq."""

import asyncio
import sys
import time

import pyomq
import pyomq.asyncio
import pytest

RECEIVES = {
    "recv": lambda sock, flags: sock.recv(flags),
    "frame": lambda sock, flags: sock.recv(flags, copy=False),
    "tracked": lambda sock, flags: sock.recv(flags, copy=False, track=True),
    "multipart": lambda sock, flags: sock.recv_multipart(flags),
    "into": lambda sock, flags: sock.recv_into(bytearray(9), flags=flags),
    "string": lambda sock, flags: sock.recv_string(flags),
    "json": lambda sock, flags: sock.recv_json(flags),
}


@pytest.fixture
def pair(inproc_endpoint):
    """A PUSH that takes two messages, and its PULL."""
    with pyomq.asyncio.Context() as ctx:
        push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
        push.sndhwm = pull.rcvhwm = 1
        push.linger = 0
        pull.bind(inproc_endpoint)
        push.connect(inproc_endpoint)
        yield push, pull


async def _fill(push):
    """Send until a send would wait. Returns how many went out."""
    count = 0
    while True:
        try:
            await push.send(b"%d" % count, pyomq.NOBLOCK)
        except pyomq.Again:
            return count
        count += 1
        # The queue behind the socket passes messages on.
        await asyncio.sleep(0.01)


@pytest.mark.parametrize("receive", RECEIVES.values(), ids=RECEIVES)
async def test_noblock_receive_raises_again(pair, receive):
    push, pull = pair
    async with asyncio.timeout(20):
        with pytest.raises(pyomq.Again):
            await receive(pull, pyomq.NOBLOCK)
        await push.send(b"1")
        assert await pull.recv() == b"1"


async def test_noblock_receive_raises_when_it_is_awaited(pair):
    _, pull = pair
    pending = pull.recv(pyomq.NOBLOCK)
    assert pending.done()
    outcome = await asyncio.gather(pending, return_exceptions=True)
    assert isinstance(outcome[0], pyomq.Again)


@pytest.mark.parametrize("receive", RECEIVES.values(), ids=RECEIVES)
async def test_receive_raises_again_after_rcvtimeo(pair, receive):
    push, pull = pair
    pull.rcvtimeo = 50
    async with asyncio.timeout(20):
        started = time.monotonic()
        with pytest.raises(pyomq.Again):
            await receive(pull, 0)
        assert time.monotonic() - started >= 0.05
        # Nothing waits any more and could take this one.
        await push.send(b"1")
        assert await pull.poll()
        assert await pull.recv() == b"1"


async def test_timeouts_leave_other_waiting_tasks_alone(pair):
    push, pull = pair
    pull.rcvtimeo = 50
    first = asyncio.ensure_future(pull.recv())
    pull.rcvtimeo = -1
    second = asyncio.ensure_future(pull.recv())
    async with asyncio.timeout(20):
        with pytest.raises(pyomq.Again):
            await first
        await push.send(b"1")
        assert await second == b"1"


@pytest.mark.parametrize("flags, timeout", [(pyomq.NOBLOCK, -1), (0, 50), (0, 0)])
@pytest.mark.parametrize("parts", [1, 2])
async def test_send_that_raises_again_sends_nothing(pair, flags, timeout, parts):
    push, pull = pair
    async with asyncio.timeout(20):
        count = await _fill(push)
        push.sndtimeo = timeout
        with pytest.raises(pyomq.Again):
            await push.send_multipart([b"late"] * parts, flags)
        push.sndtimeo = -1
        for number in range(count):
            assert await pull.recv() == b"%d" % number
        await push.send(b"last")
        assert await pull.recv() == b"last"


async def test_send_of_a_first_frame_raises_again(pair):
    push, pull = pair
    async with asyncio.timeout(20):
        count = await _fill(push)
        with pytest.raises(pyomq.Again):
            await push.send(b"first", pyomq.SNDMORE | pyomq.NOBLOCK)
        for number in range(count):
            assert await pull.recv() == b"%d" % number
        await push.send(b"whole")
        assert await pull.recv_multipart() == [b"whole"]


async def test_final_frame_can_be_sent_again(pair):
    push, pull = pair
    async with asyncio.timeout(20):
        count = await _fill(push)
        await push.send(b"first", pyomq.SNDMORE)
        with pytest.raises(pyomq.Again):
            await push.send(b"final", pyomq.NOBLOCK)
        for number in range(count):
            assert await pull.recv() == b"%d" % number
        await push.send(b"final")
        assert await pull.recv_multipart() == [b"first", b"final"]


@pytest.mark.skipif(sys.platform == "win32", reason="recv() needs the running loop")
def test_result_raises_again_after_the_timeout(pair):
    _, pull = pair
    pull.rcvtimeo = 50
    with pytest.raises(pyomq.Again):
        pull.recv().result()
