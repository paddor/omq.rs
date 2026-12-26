"""Peers whose messages wait get the same number of receives."""

import asyncio

import pyomq
import pyomq.asyncio as azmq
import pytest

pytestmark = pytest.mark.event_loop("selector", "proactor")

PEERS = 5
EACH = 6


async def wait_disconnected(monitor):
    while True:
        event = await asyncio.to_thread(monitor.recv, timeout_ms=10_000)
        if event["event"] == "disconnected":
            return


@pytest.mark.parametrize("transport", ["tcp", "inproc"])
@pytest.mark.parametrize(
    ("receiving", "sending"),
    [
        (pyomq.PULL, pyomq.PUSH),
        (pyomq.DEALER, pyomq.DEALER),
        (pyomq.GATHER, pyomq.SCATTER),
    ],
)
async def test_each_peer_gets_one_receive_per_round(
    receiving, sending, transport, tcp_endpoint, inproc_endpoint
):
    ctx = azmq.Context()
    receiver = ctx.socket(receiving)
    peers = [ctx.socket(sending) for _ in range(PEERS)]
    try:
        monitor = receiver.monitor()
        receiver.bind(tcp_endpoint if transport == "tcp" else inproc_endpoint)
        for number, peer in enumerate(peers):
            peer.connect(receiver.last_endpoint)
            for _ in range(EACH):
                await peer.send(b"%d" % number)
        # Every message is in its queue once its sender is gone.
        for peer in peers:
            peer.close(linger=10_000)
        for _ in peers:
            await wait_disconnected(monitor)

        received = [
            int(await asyncio.wait_for(receiver.recv(), 10))
            for _ in range(PEERS * EACH)
        ]
        rounds = [received[i : i + PEERS] for i in range(0, len(received), PEERS)]
        assert [sorted(turns) for turns in rounds] == [list(range(PEERS))] * EACH
    finally:
        for socket in [receiver, *peers]:
            socket.close(linger=0)
        ctx.term()
