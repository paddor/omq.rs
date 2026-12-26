"""_RecvFuture: both await and blocking .result() paths."""

import asyncio
import concurrent.futures
import os
import sys
import threading
import time
import types
from typing import Any

import pyomq
import pyomq.asyncio as zmq_async
import pytest


async def _await(value):
    return await value


def watched_loops(sock):
    """The event loops that hold a descriptor of the socket."""
    waits: Any = sock._recv_waits
    return list(waits._fds)


def test_untracked_receives_do_not_allocate_closure_cells():
    # Capturing self in a tracked-only closure still allocates a cell on
    # every ordinary receive. Keep that work off the measured hot path.
    assert not zmq_async.Socket.recv.__code__.co_cellvars
    assert not zmq_async.Socket.recv_multipart.__code__.co_cellvars


@pytest.mark.asyncio
async def test_recv_future_await(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        push.send(b"await-test")
        msg = await pull.recv()
        assert msg == b"await-test"
    finally:
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_recv_future_fast_path(tcp_endpoint):
    """Message already available returns a resolved future."""
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)
        push.send(b"fast")
        await asyncio.sleep(0.1)
        msg = await pull.recv()
        assert msg == b"fast"
    finally:
        push.close()
        pull.close()


@pytest.mark.asyncio
async def test_recv_future_done_transitions(tcp_endpoint):
    """_RecvFuture.done() transitions from False to True."""
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        fut = pull.recv()

        push.send(b"done-test")
        msg = await fut
        assert msg == b"done-test"
        assert fut.done()
        assert fut.result() == b"done-test"
    finally:
        push.close()
        pull.close()


def _result_within(future, timeout=5.0):
    """Run the blocking `.result()` without hanging the test run."""
    outcome = concurrent.futures.Future()

    def run():
        try:
            outcome.set_result(future.result())
        except BaseException as e:
            outcome.set_exception(e)

    threading.Thread(target=run, daemon=True).start()
    if not concurrent.futures.wait([outcome], timeout).done:
        pytest.fail(".result() sleeps although it can finish")
    return outcome.result()


def _blocked_send(push):
    """Fill the send queue. Return a send that waits, and how many did not."""
    accepted = 0
    while True:
        sent = push.send(b"fill")
        if isinstance(sent, zmq_async._RecvFuture):
            # The send worker may still take a message off the queue.
            time.sleep(0.05)
            if not sent.done():
                return sent, accepted
        accepted += 1


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
def test_each_pending_result_gets_its_message(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        first, second = pull.recv(), pull.recv()
        push.send(b"1")
        push.send(b"2")
        # One wake covers both messages. The first result must not use it up.
        assert _result_within(second) == b"1"
        assert _result_within(first) == b"2"
    finally:
        push.close()
        pull.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
@pytest.mark.parametrize("blocking", ["result", "shadow"])
@pytest.mark.asyncio
async def test_blocking_receive_leaves_the_wake_for_an_awaited_one(
    inproc_endpoint, monkeypatch, blocking
):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(inproc_endpoint)
        push.connect(inproc_endpoint)
        push.send(b"connected")
        assert await pull.recv() == b"connected"

        awaited = asyncio.create_task(_await(pull.recv()))
        await asyncio.sleep(0)

        messages = [b"1", b"2"]

        def wait_after_send(*args):
            while messages:
                push.send(messages.pop(0))
            return wait_readable(*args)

        wait_readable = pyomq._wait_readable
        monkeypatch.setattr(pyomq, "_wait_readable", wait_after_send)
        monkeypatch.setattr(zmq_async, "_wait_readable", wait_after_send)
        if blocking == "result":
            assert pull.recv().result() == b"1"
        else:
            assert pyomq.Socket.shadow(pull).recv() == b"1"
        assert not messages
        assert await asyncio.wait_for(awaited, timeout=5.0) == b"2"
    finally:
        push.close()
        pull.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
def test_send_result_sees_space_freed_before_it_waits(tcp_endpoint, monkeypatch):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        push.sndhwm = 1
        pull.rcvhwm = 1
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        # recv() needs an event loop when a message is there already.
        receiver = pyomq.Socket.shadow(pull)
        accepted = 0
        arm = push._send_with_backpressure

        def drain_then_arm(*args):
            for _ in range(accepted):
                assert receiver.recv() == b"fill"
            return arm(*args)

        monkeypatch.setattr(push, "_send_with_backpressure", drain_then_arm)
        while not isinstance(sent := push.send(b"fill"), zmq_async._RecvFuture):
            accepted += 1
        assert _result_within(sent) is None
        assert receiver.recv() == b"fill"
    finally:
        push.close(linger=0)
        pull.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
@pytest.mark.parametrize("blocking", ["result", "shadow"])
@pytest.mark.asyncio
async def test_blocking_send_leaves_the_wake_for_an_awaited_one(
    tcp_endpoint, monkeypatch, blocking
):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = pyomq.Context.shadow(ctx).socket(pyomq.PULL)
    try:
        push.sndhwm = 8
        push.bind(tcp_endpoint)
        pull.rcvtimeo = 5000
        sent, accepted = _blocked_send(push)
        awaited = asyncio.create_task(_await(sent))
        await asyncio.sleep(0)

        def wait_after_drain(*args):
            nonlocal accepted
            if accepted:
                pull.connect(push.last_endpoint)
            while accepted:
                assert pull.recv() == b"fill"
                accepted -= 1
            return wait_readable(*args)

        wait_readable = pyomq._wait_readable
        monkeypatch.setattr(pyomq, "_wait_readable", wait_after_drain)
        monkeypatch.setattr(zmq_async, "_wait_readable", wait_after_drain)
        # The peer frees every slot, but the queue asks for one wake.
        if blocking == "result":
            assert push.send(b"last").result() is None
        else:
            assert pyomq.Socket.shadow(push).send(b"last") is None
        assert not accepted
        assert await asyncio.wait_for(awaited, timeout=5.0) is None
        assert sorted([pull.recv(), pull.recv()]) == [b"fill", b"last"]
    finally:
        push.close(linger=0)
        pull.close()


@pytest.mark.skipif(sys.platform != "linux", reason="writes to the eventfd")
@pytest.mark.parametrize("direction", ["recv", "send"])
def test_close_wakes_every_pending_result(tcp_endpoint, monkeypatch, direction):
    ctx = zmq_async.Context()
    sock = ctx.socket(pyomq.PULL if direction == "recv" else pyomq.PUSH)
    try:
        sock.sndhwm = 1
        sock.bind(tcp_endpoint)

        if direction == "recv":
            first, second = sock.recv(), sock.recv()
        else:
            first, second = _blocked_send(sock)[0], sock.send(b"fill")
        # A wake with nothing left: another waiter took the item.
        fd = getattr(sock._sock, f"_{direction}_fd")()
        os.write(fd, (1).to_bytes(8, sys.byteorder))
        os.close(fd)

        def close_then_read(fd, size):
            sock.close(linger=0)
            return os.read(fd, size)

        def first_then_wait(*args):
            # The first wait runs to its end after the second one looked at
            # the queue and before it sleeps.
            monkeypatch.setattr(zmq_async, "_wait_readable", wait_readable)
            with pytest.raises(pyomq.ZMQError):
                first.result()
            return wait_readable(*args)

        proxy = types.SimpleNamespace(**vars(os) | {"read": close_then_read})
        monkeypatch.setattr(pyomq, "os", proxy)
        wait_readable = pyomq._wait_readable
        monkeypatch.setattr(zmq_async, "_wait_readable", first_then_wait)
        with pytest.raises(pyomq.ZMQError):
            _result_within(second)
    finally:
        sock.close(linger=0)


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
async def test_tasks_share_one_descriptor_until_the_socket_closes(tcp_endpoint):
    """A descriptor for each task made every message wake all of them."""
    loop = asyncio.get_running_loop()
    readers = []

    def add_reader(fd, *callback):
        readers.append(fd)
        type(loop).add_reader(loop, fd, *callback)

    with zmq_async.Context() as ctx:
        push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        loop.add_reader = add_reader  # ty: ignore[invalid-assignment]
        try:
            for _ in range(3):
                tasks = [asyncio.create_task(_await(pull.recv())) for _ in range(10)]
                await asyncio.sleep(0)
                for number in range(10):
                    await push.send(b"%d" % number)
                received = await asyncio.wait_for(asyncio.gather(*tasks), 20)
                assert received == [b"%d" % number for number in range(10)]
        finally:
            del loop.add_reader
        assert len(readers) == 1

        pull.close()
        async with asyncio.timeout(20):
            while watched_loops(pull):
                await asyncio.sleep(0.001)
        with pytest.raises(OSError):
            os.fstat(readers[0])


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
def test_a_new_event_loop_replaces_a_closed_one(tcp_endpoint):
    async def exchange(number):
        receive = asyncio.create_task(_await(pull.recv()))
        await asyncio.sleep(0)
        await push.send(b"%d" % number)
        assert await asyncio.wait_for(receive, 20) == b"%d" % number
        # Not the descriptor of the loop before.
        assert watched_loops(pull) == [asyncio.get_running_loop()]

    with zmq_async.Context() as ctx:
        push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        for number in range(3):
            asyncio.run(exchange(number))


@pytest.mark.skipif(sys.platform != "win32", reason="Windows callback path only")
@pytest.mark.event_loop("selector", "proactor")
@pytest.mark.asyncio
async def test_windows_cancelled_recv_does_not_stall_replacement(tcp_endpoint):
    ctx = zmq_async.Context()
    push = ctx.socket(pyomq.PUSH)
    pull = ctx.socket(pyomq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        push.connect(ep)

        for index in range(200):
            pending_task = asyncio.create_task(_await(pull.recv_multipart()))
            await asyncio.sleep(0)
            pending_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending_task
            await asyncio.sleep(0)
            assert not pull._recv_waits._wakes

            replacement_task = asyncio.create_task(_await(pull.recv_multipart()))
            push.send_multipart([str(index).encode()])
            assert await asyncio.wait_for(replacement_task, timeout=5.0) == [
                str(index).encode()
            ]
    finally:
        push.close()
        pull.close()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows callback path only")
def test_windows_socket_rejects_cross_loop_use(inproc_endpoint):
    ctx = zmq_async.Context()
    pull = ctx.socket(pyomq.PULL)
    first_loop = asyncio.new_event_loop()
    second_loop = asyncio.new_event_loop()

    async def bind_to_first_loop():
        pending = asyncio.ensure_future(pull.recv())
        pending.cancel()
        await asyncio.sleep(0)

    async def use_from_second_loop():
        with pytest.raises(RuntimeError, match="different event loop"):
            pull.recv()

    try:
        pull.bind(inproc_endpoint)
        first_loop.run_until_complete(bind_to_first_loop())
        second_loop.run_until_complete(use_from_second_loop())
    finally:
        pull.close()
        first_loop.close()
        second_loop.close()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows callback path only")
def test_windows_schedule_failure_releases_native_claim():
    class ClosingLoop:
        def is_closed(self):
            return False

        def call_soon_threadsafe(self, callback):
            raise RuntimeError("event loop closed during scheduling")

    class NativeSpy:
        def __init__(self):
            self.clear_calls = 0
            self.complete_calls = 0

        def _clear_wakeup_modes(self, **kwargs):
            self.clear_calls += 1

        def _mark_recv_drain_complete(self):
            self.complete_calls += 1

    native = NativeSpy()
    sock: Any = object.__new__(zmq_async.Socket)
    sock._sock = native
    sock._loop = ClosingLoop()
    sock._polls = set()
    sock._closed = True

    sock._schedule_recv_drain()
    sock._loop = None  # for close() in __del__

    assert native.clear_calls == 1
    assert native.complete_calls == 1


@pytest.mark.skipif(sys.platform == "win32", reason="Unix fd readiness path only")
@pytest.mark.parametrize("blocking", ["result", "shadow"])
def test_blocking_calls_take_high_descriptors(inproc_endpoint, blocking):
    """select() refuses those above 1023."""
    import resource

    assert sys.platform != "win32"
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 2048:
        pytest.skip("this process may not open enough descriptors")
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 2048), hard))
    opened: list[int] = []
    try:
        with zmq_async.Context() as ctx:
            push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
            pull.bind(inproc_endpoint)
            push.connect(inproc_endpoint)
            while not opened or opened[-1] < 1023:
                opened.append(os.dup(0))

            if blocking == "result":
                receive = pull.recv().result
            else:
                receive = pyomq.Socket.shadow(pull).recv
            with concurrent.futures.ThreadPoolExecutor(1) as executor:
                received = executor.submit(receive)
                push.send(b"1")
                assert received.result(20) == b"1"
    finally:
        for fd in opened:
            os.close(fd)
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


@pytest.mark.skipif(sys.platform == "win32", reason="recv() needs the running loop")
def test_a_receive_before_the_loop_runs_loses_nothing(inproc_endpoint):
    loop = asyncio.new_event_loop()
    try:
        with zmq_async.Context() as ctx:
            push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
            pull.bind(inproc_endpoint)
            push.connect(inproc_endpoint)
            push.send(b"1")
            push.send(b"2")
            assert loop.run_until_complete(pull.poll(5000))
            assert loop.run_until_complete(pull.recv()) == b"1"
            receive = pull.recv_multipart()
            assert loop.run_until_complete(asyncio.wait_for(receive, 5)) == [b"2"]
            receive = pull.recv()
            push.send(b"3")
            assert loop.run_until_complete(asyncio.wait_for(receive, 5)) == b"3"
    finally:
        loop.close()
