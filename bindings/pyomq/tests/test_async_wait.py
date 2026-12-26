"""asyncio.wait() on receives and sends. It uses their done callbacks."""

import asyncio

import pyomq
import pyomq.asyncio as zmq_async
import pytest
import pytest_asyncio

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.event_loop("selector", "proactor"),
]


@pytest_asyncio.fixture
async def pair(inproc_endpoint):
    with zmq_async.Context() as ctx:
        push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
        for sock in (push, pull):
            sock.linger = 0
            sock.set_hwm(1)
        pull.bind(inproc_endpoint)
        push.connect(inproc_endpoint)
        yield push, pull


async def _wait(*futures, timeout: float = 5):
    first = asyncio.FIRST_COMPLETED
    return await asyncio.wait(futures, timeout=timeout, return_when=first)


async def test_wait_returns_the_receive_that_is_done(pair):
    push, pull = pair
    stop = asyncio.get_running_loop().create_future()
    receive = pull.recv()
    asyncio.get_running_loop().call_soon(push.send, b"1")
    assert await _wait(receive, stop) == ({receive}, {stop})
    assert receive.result() == b"1"
    assert await receive == b"1"
    assert receive.exception() is None
    assert await _wait(receive) == ({receive}, set())
    assert not receive.cancel()


async def test_a_receive_that_timed_out_can_go_on(pair):
    push, pull = pair
    receive = pull.recv()
    for _ in range(3):
        assert await _wait(receive, timeout=0.01) == (set(), {receive})
    await push.send(b"1")
    assert await _wait(receive) == ({receive}, set())
    assert receive.result() == b"1"

    receive = pull.recv()
    assert await _wait(receive, timeout=0.01) == (set(), {receive})
    asyncio.get_running_loop().call_soon(push.send, b"2")
    assert await asyncio.wait_for(receive, 5) == b"2"


@pytest.mark.parametrize("cancel", [False, True])
async def test_a_receive_that_was_given_up_takes_nothing(pair, cancel):
    push, pull = pair
    receive = pull.recv()
    assert await _wait(receive, timeout=0.01) == (set(), {receive})
    if cancel:
        assert receive.cancel()
        assert receive.cancelled()
        with pytest.raises(asyncio.CancelledError):
            await receive
    await push.send(b"1")
    await asyncio.sleep(0.01)
    assert await asyncio.wait_for(pull.recv(), 5) == b"1"


async def test_wait_returns_a_send_that_had_to_wait(pair):
    push, pull = pair
    count = 0
    # The peer takes some of them meanwhile.
    while (await _wait(send := push.send(b"%d" % count), timeout=0.1))[0]:
        count += 1
    assert await pull.recv() == b"0"
    assert await _wait(send) == ({send}, set())
    for i in range(1, count + 1):
        assert await asyncio.wait_for(pull.recv(), 5) == b"%d" % i


async def test_every_waiter_of_a_receive_ends(pair):
    push, pull = pair
    receive = pull.recv()
    waiting = asyncio.create_task(_wait(receive))
    awaiting = asyncio.ensure_future(receive)
    await asyncio.sleep(0.01)
    await push.send(b"1")
    assert await asyncio.wait_for(awaiting, 5) == b"1"
    assert await waiting == ({receive}, set())

    receive = pull.recv()
    awaiting = asyncio.ensure_future(receive)
    await asyncio.sleep(0.01)
    receive.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(awaiting, 5)


async def test_wait_ends_when_the_socket_closes(pair):
    _, pull = pair
    receive = pull.recv()
    asyncio.get_running_loop().call_soon(pull.close)
    assert await _wait(receive) == ({receive}, set())
    assert isinstance(receive.exception(), pyomq.ZMQError)


async def test_wait_works_with_eager_tasks(pair):
    push, pull = pair
    asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    receive = pull.recv()
    await push.send(b"1")
    assert await _wait(receive) == ({receive}, set())
    assert receive.result() == b"1"
