"""Asyncio polls that are given up or whose socket is closed."""

import asyncio
import subprocess
import sys
import textwrap

import pyomq
import pyomq.asyncio as zmq_async
import pytest


@pytest.fixture(params=["bound", "new"])
async def pull(request, tcp_endpoint):
    """An idle PULL that has used its socket or not."""
    ctx = zmq_async.Context()
    pull = ctx.socket(pyomq.PULL)
    pull.linger = 0
    if request.param == "bound":
        pull.bind(tcp_endpoint)
    yield pull
    pull.close()
    ctx.term()


async def _give_up(poll):
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(poll, 0.01)


async def test_polls_that_time_out_leave_the_threads_free(pull):
    # More than the default executor has threads.
    for _ in range(70):
        await _give_up(pull.poll())
    assert await asyncio.wait_for(pull.poll(50), 5) == 0
    assert await asyncio.wait_for(asyncio.to_thread(lambda: "free"), 5) == "free"
    assert not pull._polls


async def test_canceled_poll_leaves_the_message(tcp_endpoint):
    with zmq_async.Context() as ctx:
        push, pull = ctx.socket(pyomq.PUSH), ctx.socket(pyomq.PULL)
        push.linger = 0
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        await _give_up(pull.poll())
        await push.send(b"1")
        assert await asyncio.wait_for(pull.poll(), 5) == pyomq.POLLIN
        assert await asyncio.wait_for(pull.recv(), 5) == b"1"


async def test_close_ends_a_poll(pull):
    other = pull.context.socket(pyomq.PULL)
    poller = zmq_async.Poller()
    poller.register(pull)
    poller.register(other)
    polls = [asyncio.create_task(p) for p in (pull.poll(), poller.poll())]
    await asyncio.sleep(0.05)
    pull.close()
    results = await asyncio.wait_for(asyncio.gather(*polls, return_exceptions=True), 5)
    assert [type(result) for result in results] == [pyomq.ContextTerminated] * 2
    assert not other._polls
    other.close()


@pytest.mark.parametrize("flags", [pyomq.POLLIN, pyomq.POLLOUT, 3])
def test_program_ends_after_a_canceled_poll(flags):
    program = textwrap.dedent(f"""
        import asyncio, pyomq, pyomq.asyncio
        async def main():
            socket = pyomq.asyncio.Context().socket(pyomq.PAIR)
            try:
                await asyncio.wait_for(socket.poll(flags={flags}), 0.05)
            except TimeoutError:
                print("timeout")
        asyncio.run(main())
    """)
    done = subprocess.run(
        [sys.executable, "-c", program],
        check=False,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert (done.returncode, done.stdout) == (0, "timeout\n"), done.stderr


@pytest.mark.parametrize("cancel", ["", "task.cancel()"])
def test_program_ends_during_a_poll(run_script, cancel):
    # Without asyncio.run(), nothing cancels the task or lets it see that.
    run_script(f"""
import asyncio, pyomq, pyomq.asyncio
async def main():
    global task
    task = asyncio.ensure_future(socket.poll())
    await asyncio.sleep(0.05)
socket = pyomq.asyncio.Context().socket(pyomq.PULL)
socket.bind("tcp://127.0.0.1:0")
asyncio.new_event_loop().run_until_complete(main())
{cancel}
""")


async def test_more_polls_than_the_event_loop_has_threads():
    # asyncio gives an event loop at most 32 threads.
    with zmq_async.Context() as ctx:
        pulls = [ctx.socket(pyomq.PULL) for _ in range(40)]
        push = ctx.socket(pyomq.PUSH)
        push.linger = 0
        pulls[-1].bind("inproc://many-polls")
        push.connect("inproc://many-polls")
        *waiting, last = [asyncio.create_task(pull.poll()) for pull in pulls]
        await asyncio.sleep(0.05)
        await push.send(b"1")
        assert await asyncio.wait_for(last, 5) == pyomq.POLLIN
        assert await asyncio.wait_for(asyncio.to_thread(lambda: "free"), 5) == "free"
        for poll in waiting:
            poll.cancel()


@pytest.mark.skipif(sys.platform != "linux", reason="forks with threads")
def test_poll_after_fork():
    program = textwrap.dedent("""
        import asyncio, os, pyomq, pyomq.asyncio
        async def main():
            with pyomq.asyncio.Context() as ctx:
                assert await ctx.socket(pyomq.PULL).poll(10) == 0
        asyncio.run(main())
        child = os.fork()
        asyncio.run(main())
        if child:
            assert os.waitpid(child, 0)[1] == 0
    """)
    done = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", program],
        check=False,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert done.returncode == 0, done.stderr
