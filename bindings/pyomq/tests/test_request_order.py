"""REQ and REP take turns as in libzmq, also with polls and descriptors."""

import asyncio
import select
import sys
import time

import pyomq as zmq
import pyomq.asyncio as zmq_async
import pytest

TIMEOUT = 5000
QUIET = 50


def sockets(ctx, *types):
    socks = [ctx.socket(kind) for kind in types]
    for sock in socks:
        sock.linger = 0
        sock.rcvtimeo = sock.sndtimeo = TIMEOUT
    return socks


def raises_efsm(call):
    with pytest.raises(zmq.ZMQError) as exc_info:
        call()
    return exc_info.value.errno == zmq.EFSM


@pytest.mark.parametrize("endpoint", ["tcp://127.0.0.1:*", "inproc://order"])
def test_a_rep_answers_before_it_receives_again(endpoint):
    with zmq.Context() as ctx:
        rep, first, second = sockets(ctx, zmq.REP, zmq.REQ, zmq.REQ)
        with rep, first, second:
            rep.bind(endpoint)
            for req in (first, second):
                req.connect(rep.getsockopt_string(zmq.LAST_ENDPOINT))
            first.send(b"one")
            assert rep.recv() == b"one"
            second.send(b"two")
            time.sleep(0.05)

            assert rep.poll(QUIET) == 0
            assert rep.getsockopt(zmq.EVENTS) == zmq.POLLOUT
            assert raises_efsm(rep.recv)
            assert raises_efsm(lambda: rep.recv(zmq.NOBLOCK))
            assert raises_efsm(rep.recv_multipart)

            rep.send(b"re one")
            assert first.recv() == b"re one"
            assert rep.poll(TIMEOUT) == zmq.POLLIN
            assert rep.recv() == b"two"
            rep.send(b"re two")
            assert second.recv() == b"re two"


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no FD")
def test_the_descriptor_tells_of_the_next_request_after_the_reply():
    with zmq.Context() as ctx:
        rep, first, second = sockets(ctx, zmq.REP, zmq.REQ, zmq.REQ)
        with rep, first, second:
            rep.bind("inproc://descriptor")
            fd = rep.getsockopt(zmq.FD)

            def next_request():
                while not rep.getsockopt(zmq.EVENTS) & zmq.POLLIN:
                    assert select.select([fd], [], [], TIMEOUT / 1000)[0]
                return rep.recv()

            for number, req in enumerate((first, second)):
                req.connect("inproc://descriptor")
                req.send(b"%d" % number)
            for number, req in enumerate((first, second)):
                assert next_request() == b"%d" % number
                assert not rep.getsockopt(zmq.EVENTS) & zmq.POLLIN
                rep.send(b"re %d" % number)
                assert req.recv() == b"re %d" % number


def test_receives_of_an_asyncio_rep_take_turns():
    async def main():
        with zmq_async.Context() as ctx:
            rep, first, second = sockets(ctx, zmq.REP, zmq.REQ, zmq.REQ)
            with rep, first, second:
                rep.bind("inproc://turns")
                for number, req in enumerate((first, second)):
                    req.connect("inproc://turns")
                    if number == 0:
                        waiting = [asyncio.ensure_future(rep.recv()) for _ in range(2)]
                        await asyncio.sleep(0.01)
                    await req.send(b"%d" % number)

                done, left = await asyncio.wait(
                    waiting, timeout=TIMEOUT / 1000, return_when=asyncio.FIRST_COMPLETED
                )
                await asyncio.sleep(0.05)
                assert [task.result() for task in done] == [b"0"]
                assert not any(task.done() for task in left)
                assert raises_efsm(rep.recv)
                assert await rep.poll(QUIET) == 0

                await rep.send(b"re 0")
                assert await first.recv() == b"re 0"
                assert await asyncio.wait_for(left.pop(), TIMEOUT / 1000) == b"1"
                await rep.send(b"re 1")
                assert await second.recv() == b"re 1"

    asyncio.run(main())


def test_an_asyncio_req_receives_after_its_request():
    async def main():
        with zmq_async.Context() as ctx:
            rep, req = sockets(ctx, zmq.REP, zmq.REQ)
            with rep, req:
                rep.bind("inproc://idle")
                req.connect("inproc://idle")
                assert raises_efsm(req.recv)
                await req.send(b"1")
                assert await rep.recv() == b"1"
                await rep.send(b"re 1")
                assert await req.recv() == b"re 1"
                assert raises_efsm(req.recv)

    asyncio.run(main())


async def outcome(value):
    return (
        await value if asyncio.isfuture(value) or hasattr(value, "__await__") else value
    )


@pytest.mark.parametrize("polls", [False, True], ids=["unseen", "polled"])
@pytest.mark.parametrize("relaxed", [False, True], ids=["strict", "relaxed"])
@pytest.mark.parametrize("module", [zmq, zmq_async], ids=["sync", "asyncio"])
def test_a_req_takes_no_reply_to_an_earlier_request(module, relaxed, polls):
    async def main():
        with module.Context() as ctx:
            router, req = sockets(ctx, zmq.ROUTER, zmq.REQ)
            with router, req:
                req.setsockopt(zmq.REQ_RELAXED, relaxed)
                router.bind("inproc://earlier")
                req.connect("inproc://earlier")

                await outcome(req.send(b"1"))
                peer, *_ = await outcome(router.recv_multipart())
                for body in (b"re 1", b"spare"):
                    await outcome(router.send_multipart([peer, b"", body]))
                if not relaxed:
                    assert await outcome(req.recv()) == b"re 1"
                if polls:
                    await asyncio.sleep(0.05)
                    assert bool(await outcome(req.poll(QUIET))) == relaxed
                await asyncio.sleep(0.05)

                await outcome(req.send(b"2"))
                assert (await outcome(router.recv_multipart()))[-1] == b"2"
                assert not await outcome(req.poll(QUIET))
                await outcome(router.send_multipart([peer, b"", b"re 2"]))
                assert await outcome(req.recv()) == b"re 2"

    asyncio.run(main())


@pytest.mark.parametrize("module", [zmq, zmq_async], ids=["sync", "asyncio"])
def test_only_a_relaxed_req_drops_the_rest_of_a_reply(module):
    async def main(relaxed):
        with module.Context() as ctx:
            router, req = sockets(ctx, zmq.ROUTER, zmq.REQ)
            with router, req:
                req.setsockopt(zmq.REQ_RELAXED, relaxed)
                router.bind("inproc://parts")
                req.connect("inproc://parts")

                await outcome(req.send(b"1"))
                peer, *_ = await outcome(router.recv_multipart())
                await outcome(router.send_multipart([peer, b"", b"re 1", b"rest"]))
                assert await outcome(req.recv()) == b"re 1"
                writable = await outcome(req.poll(0, zmq.POLLOUT))
                assert bool(writable) == relaxed
                if not relaxed:
                    assert raises_efsm(lambda: req.send(b"2"))
                    return

                await outcome(req.send(b"2"))
                assert (await outcome(router.recv_multipart()))[-1] == b"2"
                await outcome(router.send_multipart([peer, b"", b"re 2"]))
                assert await outcome(req.recv()) == b"re 2"

    asyncio.run(main(False))
    asyncio.run(main(True))
