"""Close an asyncio socket whose receive queue is full."""

import asyncio
import itertools
import threading
import time

import pyomq
import pyomq.asyncio
import pytest

# From a receive HWM of 256 on, one connection fills a ring that the
# application reads directly. All others go through the receive pump.
CASES = [(4, 1), (4, 2), (256, 1), (256, 2)]


def dealer(ctx, linger, hwm):
    sock = ctx.socket(pyomq.DEALER)
    sock.linger = linger
    sock.sndhwm = sock.rcvhwm = hwm
    return sock


async def fill(sock, body):
    """Send until the peer has taken nothing for a while."""
    await asyncio.wait_for(sock.send(body), 10)
    for sent in itertools.count(1):
        try:
            await asyncio.wait_for(sock.send(body), 0.5)
        except TimeoutError:
            return sent


def closing(sock):
    """Close, and end the context on another thread: it waits for the socket."""
    ctx = sock.context
    sock.close()
    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    return term


def ends(term, attach, endpoints):
    """Whether the context ends while another socket takes what it sends."""
    ctx = pyomq.Context()
    with ctx.socket(pyomq.DEALER) as reader:
        reader.linger = 0
        reader.rcvtimeo = 100
        for endpoint in endpoints:
            getattr(reader, attach)(endpoint)
        end = time.monotonic() + 20
        while term.is_alive() and time.monotonic() < end:
            try:
                reader.recv()
            except pyomq.Again:
                pass
    ctx.term()
    return not term.is_alive()


@pytest.mark.parametrize(("hwm", "connections"), CASES)
async def test_two_closes_with_full_receive_queues_end(hwm, connections):
    body = bytes(4_000_000 // hwm)
    ctx, peer_ctx = pyomq.asyncio.Context(), pyomq.asyncio.Context()
    bound, peer = dealer(ctx, -1, hwm), dealer(peer_ctx, -1, hwm)
    endpoints = []
    for _ in range(connections):
        bound.bind("tcp://127.0.0.1:0")
        endpoints.append(bound.last_endpoint)
        peer.connect(endpoints[-1])
    await fill(peer, body)
    await fill(bound, body)

    bound_term, peer_term = closing(bound), closing(peer)

    # The connected socket goes on with the next one that binds. The bound one
    # has freed its endpoints, so nobody can come for its messages.
    assert ends(peer_term, "bind", endpoints), "the connected socket waits for ever"
    bound_term.join(20)
    assert not bound_term.is_alive(), "the bound socket waits for ever"


@pytest.mark.parametrize(("hwm", "connections"), CASES)
async def test_a_close_with_a_full_receive_queue_delivers_its_output(hwm, connections):
    body = bytes(4_000_000 // hwm)
    ctx, peer_ctx = pyomq.asyncio.Context(), pyomq.asyncio.Context()
    sender, peer = dealer(ctx, 30_000, hwm), dealer(peer_ctx, 0, hwm)
    for _ in range(connections):
        sender.bind("tcp://127.0.0.1:0")
        peer.connect(sender.last_endpoint)
    await fill(peer, body)
    sent = await fill(sender, body)

    term = closing(sender)
    for _ in range(sent):
        assert len(await asyncio.wait_for(peer.recv(), 10)) == len(body)
    term.join(20)
    assert not term.is_alive()
    peer.close()
