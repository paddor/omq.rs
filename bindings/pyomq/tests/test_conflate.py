"""CONFLATE on a receiver keeps only the last message of each peer."""

import asyncio
import subprocess
import sys
import time

import pyomq
import pyomq.asyncio
import pytest

LAST = 100
PAIRS = [
    (pyomq.PUB, pyomq.SUB),
    (pyomq.PUSH, pyomq.PULL),
    (pyomq.DEALER, pyomq.DEALER),
]
ENDPOINTS = ["tcp://127.0.0.1:*", "inproc://conflate"]


def connect(ctx, kinds, endpoint):
    sender, receiver = (ctx.socket(kind) for kind in kinds)
    receiver.conflate = 1
    for sock in (sender, receiver):
        sock.linger = 0
        sock.sndtimeo = sock.rcvtimeo = 20_000
    if kinds[1] == pyomq.SUB:
        receiver.subscribe(b"")
    sender.bind(endpoint)
    receiver.connect(sender.last_endpoint.decode())
    return sender, receiver


@pytest.mark.parametrize("endpoint", ENDPOINTS)
@pytest.mark.parametrize("kinds", PAIRS)
async def test_async_receiver_gets_the_last_of_messages_sent_one_by_one(
    kinds, endpoint
):
    """The queue behind the socket takes each message before the next one comes."""
    with pyomq.asyncio.Context() as ctx:
        sender, receiver = connect(ctx, kinds, endpoint)
        # A PUB does not tell when it knows the subscription.
        while kinds[0] == pyomq.PUB and not await receiver.poll(10):
            await sender.send(b"0")

        for number in range(1, LAST + 1):
            await sender.send(b"%d" % number)
            await asyncio.sleep(0.002)

        received = [int(await receiver.recv())]
        while received[-1] != LAST:
            received.append(int(await receiver.recv()))
        # The last ones may come while this reads.
        assert len(received) < LAST / 2

        assert not await receiver.poll(0)
        await sender.send(b"next")
        assert await receiver.poll(20_000)
        assert await receiver.recv() == b"next"
        sender.close()
        receiver.close()


def connect_senders(ctx, kinds, endpoint):
    """Three senders to one receiver that binds."""
    receiver = ctx.socket(kinds[1])
    receiver.conflate = 1
    if kinds[1] == pyomq.SUB:
        receiver.subscribe(b"")
    receiver.bind(endpoint)
    senders = [ctx.socket(kinds[0]) for _ in range(3)]
    for sender in senders:
        sender.connect(receiver.last_endpoint.decode())
    for sock in (receiver, *senders):
        sock.linger = 20_000
        sock.sndtimeo = sock.rcvtimeo = 20_000
    return senders, receiver


def check_received(received):
    """Each sender's last message arrived, and nearly none before it."""
    for index in range(3):
        numbers = [number for sender, number in received if sender == index]
        assert numbers == sorted(set(numbers))
        assert numbers[-1] == LAST
        # The last ones may come while the test reads.
        assert len(numbers) < LAST / 2


@pytest.mark.parametrize("endpoint", ENDPOINTS)
@pytest.mark.parametrize("kinds", PAIRS)
async def test_async_receiver_gets_the_last_message_of_each_peer(kinds, endpoint):
    with pyomq.asyncio.Context() as ctx:
        senders, receiver = connect_senders(ctx, kinds, endpoint)
        for index, sender in enumerate(senders):
            message = None
            while not message or message[0] != index:
                await sender.send(bytes([index, 0]))
                message = await receiver.recv() if await receiver.poll(10) else None

        for number in range(1, LAST + 1):
            for index, sender in enumerate(senders):
                await sender.send(bytes([index, number]))
            await asyncio.sleep(0.002)
        for sender in senders:
            sender.close()

        received = []
        while sum(number == LAST for _, number in received) < 3:
            message = await asyncio.wait_for(receiver.recv(), 20)
            received.append(tuple(message))
        check_received(received)
        assert not await receiver.poll(0)
        receiver.close()


@pytest.mark.parametrize("endpoint", ENDPOINTS)
@pytest.mark.parametrize("kinds", PAIRS)
def test_receiver_gets_the_last_message_of_each_peer(kinds, endpoint):
    with pyomq.Context() as ctx:
        senders, receiver = connect_senders(ctx, kinds, endpoint)
        for index, sender in enumerate(senders):
            message = None
            while not message or message[0] != index:
                sender.send(bytes([index, 0]))
                message = receiver.recv() if receiver.poll(10) else None

        for number in range(1, LAST + 1):
            for index, sender in enumerate(senders):
                sender.send(bytes([index, number]))
            # A poll must not take a message out of the socket.
            receiver.poll(0)
            time.sleep(0.002)
        for sender in senders:
            sender.close()

        received = []
        while sum(number == LAST for _, number in received) < 3:
            assert receiver.poll(20_000)
            received.append(tuple(receiver.recv()))
        check_received(received)
        assert not receiver.poll(0)
        with pytest.raises(pyomq.Again):
            receiver.recv(pyomq.NOBLOCK)
        receiver.close()


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_poll_does_not_hold_on_to_an_old_message(endpoint):
    with pyomq.Context() as ctx:
        push, pull = connect(ctx, (pyomq.PUSH, pyomq.PULL), endpoint)
        push.send(b"old")
        assert pull.poll(20_000)
        push.send(b"new")
        time.sleep(0.3)
        assert pull.recv() == b"new"
        push.close()
        pull.close()


def test_replacing_a_python_buffer_does_not_hang():
    """The release of the old buffer takes the GIL, which the receiver holds."""
    script = """
import threading
import pyomq

ctx = pyomq.Context()
push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
push.conflate = pull.conflate = 1
push.linger = 0
push.bind("inproc://buffers")
pull.connect("inproc://buffers")

def send():
    for _ in range(100_000):
        push.send(memoryview(bytearray(1000)), copy=False)

sender = threading.Thread(target=send)
sender.start()
while sender.is_alive():
    try:
        pull.recv(pyomq.NOBLOCK)
    except pyomq.Again:
        pass
push.close()
pull.close()
ctx.term()
"""
    subprocess.run([sys.executable, "-c", script], check=True, timeout=60)


@pytest.mark.parametrize("context", [pyomq.Context, pyomq.asyncio.Context])
@pytest.mark.parametrize("option", [pyomq.SUBSCRIBE, None])
@pytest.mark.parametrize("kinds", [(pyomq.PUB, pyomq.SUB), (pyomq.RADIO, pyomq.DISH)])
async def test_options_apply_after_subscribe_and_join(context, option, kinds):
    """As in pyzmq, options count until the first bind or connect."""

    async def result(value):
        return (
            await value
            if asyncio.iscoroutine(value) or asyncio.isfuture(value)
            else value
        )

    with context() as ctx:
        sender, receiver = (ctx.socket(kind) for kind in kinds)
        if kinds[1] == pyomq.DISH:
            receiver.join("t")
        elif option is None:
            receiver.subscribe(b"")
        else:
            receiver.setsockopt(option, b"")
        receiver.conflate = 1
        for sock in (sender, receiver):
            sock.linger = 0
            sock.sndtimeo = sock.rcvtimeo = 20_000
        sender.bind("inproc://late-options")
        # Returns once the sender knows the subscription.
        receiver.connect("inproc://late-options")

        group = {"group": "t"} if kinds[0] == pyomq.RADIO else {}
        for number in range(1, LAST + 1):
            await result(sender.send(b"%d" % number, **group))
        await asyncio.sleep(0.2)

        received = [int(await result(receiver.recv()))]
        while received[-1] != LAST:
            received.append(int(await result(receiver.recv())))
        assert len(received) < 10
        sender.close()
        receiver.close()
