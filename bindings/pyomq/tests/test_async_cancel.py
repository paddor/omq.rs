"""Receives and sends that are given up by a timeout or a cancellation."""

import asyncio
import random
import threading
import time

import pyomq
import pyomq.asyncio as zmq_async
import pytest

pytestmark = pytest.mark.event_loop("selector", "proactor")


@pytest.fixture(params=["tcp", "inproc"])
async def pair(request, tcp_endpoint, inproc_endpoint):
    """A connected PUSH and PULL with small queues."""
    async for sockets in _pair(
        tcp_endpoint if request.param == "tcp" else inproc_endpoint
    ):
        yield sockets


@pytest.fixture
async def inproc_pair(inproc_endpoint):
    """The same over inproc, where only a few messages fit in between."""
    async for sockets in _pair(inproc_endpoint):
        yield sockets


async def _pair(endpoint):
    ctx = zmq_async.Context()
    push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
    push.linger = pull.linger = 0
    push.sndhwm = pull.rcvhwm = 4
    pull.bind(endpoint)
    push.connect(pull.last_endpoint)
    await push.send(b"connected")
    assert await asyncio.wait_for(pull.recv(), 5) == b"connected"
    yield push, pull
    push.close()
    pull.close()
    ctx.term()


async def _await(value):
    return await value


async def _start(*awaitables):
    """Run each in a task until it waits."""
    tasks = [asyncio.create_task(_await(value)) for value in awaitables]
    await asyncio.sleep(0.05)
    return tasks


def _keep_loop_busy(step):
    """Run the step. What it causes, and every timer that ends meanwhile, comes
    in the next turn of the event loop."""
    step()
    time.sleep(0.15)


RECEIVES = {
    "recv": lambda s: s.recv(),
    "recv frame": lambda s: s.recv(copy=False),
    "recv tracked": lambda s: s.recv(copy=False, track=True),
    "recv_multipart": lambda s: s.recv_multipart(),
    "recv_multipart frames": lambda s: s.recv_multipart(copy=False),
    "recv_multipart tracked": lambda s: s.recv_multipart(copy=False, track=True),
    "recv_string": lambda s: s.recv_string(),
    "recv_json": lambda s: s.recv_json(),
    "recv_pyobj": lambda s: s.recv_pyobj(),
    "recv_into": lambda s: s.recv_into(bytearray(1)),
    "recv_serialized": lambda s: s.recv_serialized(bytes),
}


@pytest.mark.parametrize("receive", RECEIVES.values(), ids=RECEIVES.keys())
async def test_timeout_keeps_a_message_that_comes_with_it(inproc_pair, receive):
    push, pull = inproc_pair
    (waiting,) = await _start(asyncio.wait_for(receive(pull), 0.15))
    _keep_loop_busy(lambda: push.send(b"1"))
    with pytest.raises(TimeoutError):
        await waiting
    await push.send(b"2")
    assert await asyncio.wait_for(pull.recv(), 5) == b"1"
    assert await asyncio.wait_for(pull.recv(), 5) == b"2"


async def test_timeout_keeps_a_message_of_recv_from():
    ctx = zmq_async.Context()
    router, dealer = ctx.socket(pyomq.ROUTER), ctx.socket(pyomq.DEALER)
    try:
        router.linger = dealer.linger = 0
        dealer.identity = b"dealer"
        router.bind("tcp://127.0.0.1:0")
        dealer.connect(router.last_endpoint)
        await dealer.send(b"connected")
        await asyncio.wait_for(router.recv_from(), 5)

        (waiting,) = await _start(asyncio.wait_for(router.recv_from(), 0.15))
        _keep_loop_busy(lambda: dealer.send(b"1"))
        with pytest.raises(TimeoutError):
            await waiting
        identity, body = await asyncio.wait_for(router.recv_from(), 5)
        assert (bytes(identity), body) == (b"dealer", [b"1"])
    finally:
        router.close()
        dealer.close()
        ctx.term()


@pytest.mark.parametrize("group", ["task", "gather"])
async def test_canceled_receive_leaves_its_message_to_the_next(pair, group):
    push, pull = pair
    first = asyncio.ensure_future(pull.recv())
    canceled = first if group == "task" else asyncio.gather(first)
    (second,) = await _start(pull.recv())
    # The wake of the first one comes before the cancellation, its run after.
    asyncio.get_running_loop().call_later(0.1, lambda: canceled.cancel())
    _keep_loop_busy(lambda: push.send(b"1"))
    assert await asyncio.wait_for(second, 5) == b"1"
    assert first.cancelled()


async def test_waiting_receives_get_messages_in_order(pair):
    push, pull = pair
    waiting = await _start(*(pull.recv() for _ in range(6)))
    waiting.pop(3).cancel()
    for i in range(5):
        await push.send(b"%d" % i)
    received = await asyncio.wait_for(asyncio.gather(*waiting), 5)
    assert received == [b"0", b"1", b"2", b"3", b"4"]


async def test_receive_that_is_never_awaited_takes_nothing(pair):
    push, pull = pair
    dropped, awaited, late = pull.recv(), pull.recv(), pull.recv()
    await push.send(b"1")
    await push.send(b"2")
    await asyncio.sleep(0.05)
    del dropped
    assert await asyncio.wait_for(awaited, 5) == b"1"
    done, _ = await asyncio.wait({asyncio.ensure_future(late)}, timeout=5)
    assert [task.result() for task in done] == [b"2"]


async def test_receive_stays_canceled(pair):
    push, pull = pair
    receive = pull.recv()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(receive, 0.01)
    await push.send(b"1")
    with pytest.raises(asyncio.CancelledError):
        await receive
    assert await asyncio.wait_for(pull.recv(), 5) == b"1"


async def test_one_task_at_a_time_awaits_a_receive(pair):
    push, pull = pair
    receive = pull.recv()
    (waiting,) = await _start(receive)
    with pytest.raises(RuntimeError, match="another task"):
        await receive
    await push.send(b"1")
    assert await asyncio.wait_for(waiting, 5) == b"1"
    assert await receive == b"1"


async def _fill(push):
    """Send until a send waits. Return it and the number of messages before."""
    count = 0
    while True:
        sent = push.send(b"fill")
        # The connection may still take a message off the queue.
        await asyncio.sleep(0.05)
        if not sent.done():
            return sent, count
        count += 1


async def _receive(pull, count):
    return [await asyncio.wait_for(pull.recv(), 5) for _ in range(count)]


async def test_timeout_of_a_send_means_that_it_was_not_sent(inproc_pair):
    push, pull = inproc_pair
    _, count = await _fill(push)
    (waiting,) = await _start(asyncio.wait_for(push.send(b"late"), 0.15))
    receiver = pyomq.Socket.shadow(pull)
    pull.rcvtimeo = 5000
    _keep_loop_busy(lambda: [receiver.recv() for _ in range(count)])
    with pytest.raises(TimeoutError):
        await waiting
    await asyncio.wait_for(push.send(b"last"), 5)
    assert await _receive(pull, 1) == [b"last"]


async def test_waiting_sends_go_out_in_order(inproc_pair):
    push, pull = inproc_pair
    blocked, count = await _fill(push)
    waiting = await _start(blocked, *(push.send(b"%d" % i) for i in range(5)))
    waiting.pop(3).cancel()
    received = await _receive(pull, count + 1 + 4)
    assert received == [b"fill"] * (count + 1) + [b"0", b"1", b"3", b"4"]
    await asyncio.wait_for(asyncio.gather(*waiting), 5)


async def test_random_timeouts_lose_nothing(pair):
    push, pull = pair
    rng = random.Random(1)
    count = 2000

    def send_all():
        sender = pyomq.Socket.shadow(push)
        for i in range(count):
            sender.send(b"%d" % i)
            time.sleep(rng.expovariate(5000))

    async def receive():
        while len(received) < count:
            try:
                received.append(
                    int(await asyncio.wait_for(pull.recv(), rng.random() / 1000))
                )
            except TimeoutError:
                pass

    received: list[int] = []
    thread = threading.Thread(target=send_all)
    thread.start()
    try:
        await asyncio.wait_for(asyncio.gather(*(receive() for _ in range(4))), 30)
    finally:
        thread.join()
    assert received == list(range(count))


async def test_close_ends_every_waiting_call(inproc_pair):
    push, pull = inproc_pair
    blocked, _ = await _fill(push)
    sends = await _start(blocked, push.send(b"blocked"))
    pull.close()
    push.close()

    with zmq_async.Context() as ctx:
        idle = ctx.socket(pyomq.PULL)
        receives = await _start(idle.recv(), idle.recv_multipart())
        idle.close()
        results = await asyncio.wait_for(
            asyncio.gather(*sends, *receives, return_exceptions=True), 5
        )
    assert len(results) == 4
    assert all(isinstance(result, pyomq.ZMQError) for result in results)


async def test_cancellation_can_close_the_socket(inproc_pair):
    push, _ = inproc_pair

    class Exporter:
        """Closes the socket when the canceled send releases the buffer."""

        def __buffer__(self, flags):
            return memoryview(bytearray(100_000))

        def __release_buffer__(self, view):
            push.close(0)

    await _fill(push)
    first, second = await _start(push.send(Exporter(), copy=False), push.send(b"2"))
    first.cancel()
    with pytest.raises(pyomq.ZMQError):
        await asyncio.wait_for(second, 5)
    assert first.cancelled()
    assert push.closed


@pytest.mark.parametrize("track", [False, True])
async def test_a_send_that_is_done_cannot_time_out(inproc_pair, track):
    push, pull = inproc_pair

    def send():
        return push.send(b"sent", copy=not track, track=track)

    # The deadline of a program can be over when it calls this.
    tracker = await asyncio.wait_for(send(), 0)
    assert (tracker is not None) == track
    assert not asyncio.ensure_future(send()).cancel()
    assert len(await asyncio.gather(send(), send())) == 2
    done, pending = await asyncio.wait({asyncio.ensure_future(send())})
    assert (len(done), len(pending)) == (1, 0)
    for _ in range(5):
        assert await asyncio.wait_for(pull.recv(), 5) == b"sent"
    assert not await pull.poll(0)


@pytest.mark.parametrize("track", [False, True])
def test_a_program_can_send_before_the_loop_runs(track):
    loop = asyncio.new_event_loop()
    try:
        with zmq_async.Context() as ctx:
            push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
            pull.bind("inproc://no-loop")
            push.connect("inproc://no-loop")
            sent = push.send(b"sent", copy=not track, track=track)
            assert (loop.run_until_complete(sent) is not None) == track
            assert loop.run_until_complete(pull.poll(5000))
    finally:
        loop.close()
