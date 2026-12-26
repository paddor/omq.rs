"""Exception hierarchy and promotion tests."""

import errno
import os

import pyomq as zmq
import pyomq.asyncio as zmq_async
import pytest


def test_again_on_rcvtimeo(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.setsockopt(zmq.RCVTIMEO, 50)
        with pytest.raises(zmq.Again):
            pull.recv()
    finally:
        pull.close()
        ctx.term()


def test_again_is_zmqerror():
    assert issubclass(zmq.Again, zmq.ZMQError)


def test_again_is_zmqbaseerror():
    assert issubclass(zmq.Again, zmq.error.ZMQBaseError)


def test_again_errno(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.setsockopt(zmq.RCVTIMEO, 50)
        with pytest.raises(zmq.Again) as exc_info:
            pull.recv()
        assert exc_info.value.errno == errno.EAGAIN
    finally:
        pull.close()
        ctx.term()


def test_closed_socket_raises_context_terminated(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.close()
        with pytest.raises(zmq.ContextTerminated):
            pull.recv()
    finally:
        ctx.term()


def test_context_terminated_errno(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.close()
        with pytest.raises(zmq.ContextTerminated) as exc_info:
            pull.recv()
        assert exc_info.value.errno == zmq.ETERM
    finally:
        ctx.term()


def test_zmqerror_on_bind_invalid_address():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PULL)
    try:
        with pytest.raises(zmq.ZMQError):
            sock.bind("tcp://999.999.999.999:0")
    finally:
        sock.close()
        ctx.term()


def test_zmqbinderror_is_zmqbaseerror():
    assert issubclass(zmq.ZMQBindError, zmq.error.ZMQBaseError)


def test_zmqbinderror_not_zmqerror():
    assert not issubclass(zmq.ZMQBindError, zmq.ZMQError)


def test_zmqerror_catches_subclasses(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.setsockopt(zmq.RCVTIMEO, 50)
        with pytest.raises(zmq.ZMQError):
            pull.recv()
    finally:
        pull.close()
        ctx.term()


def test_zmqbaseerror_catches_all(tcp_endpoint):
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.bind(tcp_endpoint)
        ep = pull.last_endpoint
        pull.setsockopt(zmq.RCVTIMEO, 50)
        with pytest.raises(zmq.error.ZMQBaseError):
            pull.recv()
    finally:
        pull.close()
        ctx.term()


def test_zmqbaseerror_catches_binderror():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PULL)
    try:
        with pytest.raises(zmq.error.ZMQBaseError):
            sock.bind("tcp://999.999.999.999:0")
    finally:
        sock.close()
        ctx.term()


def test_from_native_unknown_errno():
    from pyomq import _native

    exc = _native.ZMQError("test error")
    exc.errno = 9999
    promoted = zmq.error.from_native(exc)
    assert type(promoted) is zmq.ZMQError
    assert promoted.errno == 9999


def test_not_implemented_error():
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PUSH)
    try:
        with pytest.raises(zmq.error.NotImplementedError):
            sock.setsockopt(zmq.AFFINITY, 0)
    finally:
        sock.close()
        ctx.term()


@pytest.mark.parametrize(
    "call",
    [
        lambda sock: sock.poll(),
        lambda sock: sock.recv(),
        lambda sock: sock.monitor(),
        lambda sock: sock.connections(),
        lambda sock: zmq.select([sock], [], []),
        lambda sock: zmq.proxy(sock, sock),
    ],
    ids=["poll", "recv", "monitor", "connections", "select", "proxy"],
)
def test_calls_on_a_closed_socket_raise_context_terminated(call):
    with zmq.Context() as ctx:
        sock = ctx.socket(zmq.PAIR)
        sock.close()
        with pytest.raises(zmq.ContextTerminated):
            call(sock)


def test_a_quiet_monitor_raises_again():
    with zmq.Context() as ctx, ctx.socket(zmq.PAIR) as sock:
        monitor = sock.monitor()
        with pytest.raises(zmq.Again):
            monitor.recv(1)
        with pytest.raises(zmq.Again):
            monitor.recv_nowait()


@pytest.mark.parametrize("module", [zmq, zmq_async], ids=["sync", "asyncio"])
def test_sends_in_a_wrong_state_have_the_errno_of_pyzmq(module):
    def errno_of(send):
        with pytest.raises(zmq.ZMQError) as exc_info:
            send(b"x")
        return exc_info.value.errno

    with module.Context() as ctx, ctx.socket(zmq.REP) as rep:
        rep.bind("inproc://state")
        assert errno_of(rep.send) == zmq.EFSM
        with ctx.socket(zmq.REQ) as req:
            req.connect("inproc://state")
            req.send(b"1")
            assert errno_of(req.send) == zmq.EFSM
        with ctx.socket(zmq.SUB) as sub:
            assert errno_of(sub.send) == zmq.ENOTSUP


@pytest.mark.parametrize("flags", [0, zmq.NOBLOCK], ids=["blocking", "nonblocking"])
def test_receives_that_can_get_nothing_raise(flags):
    def errno_of(sock):
        sock.rcvtimeo = 2000
        with pytest.raises(zmq.ZMQError) as exc_info:
            sock.recv(flags)
        return exc_info.value.errno

    with zmq.Context() as ctx:
        with ctx.socket(zmq.PUB) as pub:
            assert errno_of(pub) == zmq.ENOTSUP
        with ctx.socket(zmq.REP) as rep, ctx.socket(zmq.REQ) as req:
            assert errno_of(req) == zmq.EFSM
            rep.bind("inproc://state")
            req.connect("inproc://state")
            assert errno_of(req) == zmq.EFSM
            req.send(b"1")
            req.rcvtimeo = 10
            with pytest.raises(zmq.Again):
                req.recv(flags)
            assert rep.recv() == b"1"
            rep.send(b"re 1")
            assert req.recv() == b"re 1"
            assert errno_of(req) == zmq.EFSM


def test_errno_constants():
    assert zmq.ENOTSOCK == errno.ENOTSOCK
    assert zmq.ECONNREFUSED == errno.ECONNREFUSED
    assert "state" in zmq.strerror(zmq.EFSM)
    assert zmq.strerror(zmq.EINVAL) == os.strerror(errno.EINVAL)
