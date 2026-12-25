"""PAIR and CHANNEL receive the messages of successive peers in order."""

import asyncio

import pyomq
import pyomq.asyncio as azmq
import pytest

pytestmark = pytest.mark.event_loop("selector", "proactor")

CONNECTIONS = 5
EACH = 4


async def wait_disconnected(monitor):
    while True:
        event = await asyncio.to_thread(monitor.recv, timeout_ms=10_000)
        if event["event"] == "disconnected":
            return


@pytest.mark.parametrize("transport", ["tcp", "inproc"])
@pytest.mark.parametrize("kind", [pyomq.PAIR, pyomq.CHANNEL])
async def test_unread_messages_of_earlier_peers_come_first(
    kind, transport, tcp_endpoint, inproc_endpoint
):
    ctx = azmq.Context()
    receiver = ctx.socket(kind)
    try:
        monitor = receiver.monitor()
        receiver.bind(tcp_endpoint if transport == "tcp" else inproc_endpoint)
        for connection in range(CONNECTIONS):
            sender = ctx.socket(kind)
            sender.connect(receiver.last_endpoint)
            for index in range(EACH):
                await sender.send(b"%d" % (connection * EACH + index))
            sender.close(linger=10_000)
            await wait_disconnected(monitor)

        expected = list(range(CONNECTIONS * EACH))
        received = [int(await asyncio.wait_for(receiver.recv(), 10)) for _ in expected]
        assert received == expected
    finally:
        receiver.close(linger=0)
        ctx.term()
