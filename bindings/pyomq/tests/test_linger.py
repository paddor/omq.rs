"""Closed sockets go on sending, and Context.term() waits for them."""

import gc
import inspect
import sys
import threading

import pyomq
import pyomq.asyncio
import pytest

# More than any test needs. A test that would hang without a limit fails.
LINGER = 15_000


@pytest.fixture(params=[pyomq, pyomq.asyncio], ids=["sync", "asyncio"])
def new_context(request):
    return request.param.Context


@pytest.fixture
def pull():
    """Not bound yet, so what a peer sends has to wait."""
    ctx = pyomq.Context()
    sock = ctx.socket(pyomq.PULL)
    sock.rcvtimeo = 10_000
    yield sock
    ctx.destroy(linger=0)


@pytest.fixture
def endpoint(pull):
    pull.bind("tcp://127.0.0.1:0")
    endpoint = pull.last_endpoint
    pull.unbind(endpoint)
    return endpoint


def push_to(ctx, endpoint, linger=LINGER):
    push = ctx.socket(pyomq.PUSH)
    push.linger = linger
    push.connect(endpoint)
    return push


async def send(push, message):
    sent = push.send(message)
    if inspect.isawaitable(sent):
        await sent


def ends(term):
    term.join(10)
    return not term.is_alive()


async def test_term_waits_for_the_messages_of_a_closed_socket(
    new_context, pull, endpoint
):
    ctx = new_context()
    push = push_to(ctx, endpoint)
    for number in range(10):
        await send(push, b"%d" % number)
    push.close()

    # close() has returned, although nothing is sent yet.
    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    pull.bind(endpoint)
    assert [pull.recv() for _ in range(10)] == [b"%d" % n for n in range(10)]
    assert ends(term)


async def test_nothing_is_lost_by_default(new_context, pull, endpoint):
    ctx = new_context()
    push = ctx.socket(pyomq.PUSH)
    push.connect(endpoint)
    await send(push, b"message")
    push.close()

    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    pull.bind(endpoint)
    assert pull.recv() == b"message"
    assert ends(term)


@pytest.mark.parametrize(
    ("name", "linger"),
    [("PUSH", -1), ("PUB", -1), ("REQ", -1), ("SUB", 0), ("XSUB", 0), ("DISH", 0)],
)
def test_default_linger(new_context, name, linger):
    with new_context() as ctx:
        assert ctx.socket(getattr(pyomq, name)).linger == linger


async def test_a_context_that_is_dropped_still_sends(new_context, pull, endpoint):
    async def send_and_forget():
        push = push_to(new_context(), endpoint)
        await send(push, b"message")

    await send_and_forget()
    gc.collect()
    pull.bind(endpoint)
    assert pull.recv() == b"message"


async def test_the_owner_waits_for_the_sockets_of_a_shared_context(
    new_context, pull, endpoint
):
    owner = new_context()
    shared = new_context.from_share_key(owner.share_key())
    push = push_to(shared, endpoint)
    await send(push, b"message")
    push.close()
    shared.term()

    term = threading.Thread(target=owner.term, daemon=True)
    term.start()
    pull.bind(endpoint)
    assert pull.recv() == b"message"
    assert ends(term)


async def test_the_owner_closes_the_sockets_of_its_shadows(new_context, pull, endpoint):
    owner = new_context()
    # Nobody holds the one in between.
    shadow = pyomq.Context.shadow(new_context.shadow(owner))
    push = push_to(shadow, endpoint)
    await send(push, b"message")

    term = threading.Thread(target=owner.term, daemon=True)
    term.start()
    pull.bind(endpoint)
    assert pull.recv() == b"message"
    assert ends(term)
    assert push.closed
    assert shadow.closed


async def test_destroy_limits_the_linger_of_shadows(new_context, endpoint):
    owner = new_context()
    push = push_to(new_context.shadow(owner), endpoint, linger=-1)
    await send(push, b"nobody comes")
    term = threading.Thread(target=owner.destroy, args=(0,), daemon=True)
    term.start()
    assert ends(term)


async def test_the_linger_time_limits_term(new_context, endpoint):
    ctx = new_context()
    push = push_to(ctx, endpoint, linger=100)
    await send(push, b"nobody comes")
    push.close()

    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    assert ends(term)


async def test_a_closed_socket_frees_its_endpoint(new_context):
    ctx, peer_ctx = new_context(), pyomq.Context()
    push, pull = ctx.socket(pyomq.PUSH), peer_ctx.socket(pyomq.PULL)
    push.linger = -1
    push.sndhwm = pull.rcvhwm = 4
    push.sndtimeo = 200
    push.bind("tcp://127.0.0.1:0")
    endpoint = push.last_endpoint
    pull.connect(endpoint)
    with pytest.raises(pyomq.Again):
        while True:
            await send(push, bytes(300_000))

    close = threading.Thread(target=push.close, daemon=True)
    close.start()
    assert ends(close)
    ctx.socket(pyomq.PUSH).bind(endpoint)

    # The peer was the only one that could take the rest.
    peer_ctx.destroy(linger=0)
    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    assert ends(term)


async def test_a_message_for_nobody_does_not_keep_term(new_context):
    ctx = new_context()
    push = push_to(ctx, "inproc://test-linger-nobody", linger=-1)
    await send(push, b"message")
    push.close()

    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    assert ends(term)


async def test_a_message_without_an_endpoint_does_not_keep_term():
    # A synchronous send() waits for the endpoint.
    ctx = pyomq.asyncio.Context()
    push = push_to(ctx, "tcp://127.0.0.1:1", linger=-1)
    push.disconnect("tcp://127.0.0.1:1")
    push.send(b"message")
    push.close()

    term = threading.Thread(target=ctx.term, daemon=True)
    term.start()
    assert ends(term)


async def test_a_bound_socket_waits_for_the_first_peer(pull):
    ctx = pyomq.asyncio.Context()
    push = ctx.socket(pyomq.PUSH)
    push.linger = LINGER
    push.bind("tcp://127.0.0.1:0")
    endpoint = push.last_endpoint
    await push.send(b"message")
    push.close()

    pull.connect(endpoint)
    assert pull.recv() == b"message"
    ctx.term()


@pytest.mark.skipif(sys.platform == "win32", reason="no setitimer on Windows")
def test_a_signal_ends_term(run_script):
    out = run_script("""
import signal
import pyomq as zmq

signal.signal(signal.SIGALRM, lambda *_: 1 / 0)
ctx = zmq.Context()
pull = zmq.Context().socket(zmq.PULL)
pull.bind("tcp://127.0.0.1:0")
endpoint = pull.last_endpoint
pull.unbind(endpoint)
push = ctx.socket(zmq.PUSH)
push.linger = 10_000
push.connect(endpoint)
push.send(b"message")
push.close()
signal.setitimer(signal.ITIMER_REAL, 0.2)
try:
    ctx.term()
except ZeroDivisionError:
    print("interrupted")
pull.rcvtimeo = 9_000
pull.bind(endpoint)
print(pull.recv())
ctx.term()
""")
    assert out.split() == ["interrupted", "b'message'"]
