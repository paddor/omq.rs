"""setsockopt / getsockopt round-trip + behaviour for Group A, B, C."""

import asyncio
import threading
import time

import pyomq as zmq
import pyomq.asyncio as zmq_async
import pytest


def _push():
    ctx = zmq.Context()
    s = ctx.socket(zmq.PUSH)
    return ctx, s


# Group A: direct value mapping.


def test_linger_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.LINGER, 50)
        assert s.getsockopt(zmq.LINGER) == 50
        s.setsockopt(zmq.LINGER, -1)  # forever
        assert s.getsockopt(zmq.LINGER) == -1
    finally:
        s.close()
        ctx.term()


def test_sndhwm_rcvhwm():
    ctx = zmq.Context()
    s = ctx.socket(zmq.PUSH)
    r = ctx.socket(zmq.PULL)
    try:
        s.setsockopt(zmq.SNDHWM, 64)
        r.setsockopt(zmq.RCVHWM, 32)
        assert s.getsockopt(zmq.SNDHWM) == 64
        assert r.getsockopt(zmq.RCVHWM) == 32
    finally:
        s.close()
        r.close()
        ctx.term()


def test_hwm_defaults_to_1000_and_reads_back_zero():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.SNDHWM) == 1000
        assert s.getsockopt(zmq.RCVHWM) == 1000
        s.setsockopt(zmq.SNDHWM, 0)
        s.setsockopt(zmq.RCVHWM, 0)
        assert s.getsockopt(zmq.SNDHWM) == 0
        assert s.getsockopt(zmq.RCVHWM) == 0
    finally:
        s.close()
        ctx.term()


def test_sndhwm_zero_queues_past_the_default_hwm():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.SNDHWM, 0)
        s.connect("tcp://127.0.0.1:1")
        # No peer ever reads: a default HWM would refuse past 1000.
        for _ in range(5000):
            s.send(b"x", zmq.NOBLOCK)
    finally:
        s.setsockopt(zmq.LINGER, 0)
        s.close()
        ctx.term()


def test_hwm_rejects_negative():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.SNDHWM, 64)
        s.setsockopt(zmq.RCVHWM, 32)

        with pytest.raises(ValueError):
            s.setsockopt(zmq.SNDHWM, -1)
        with pytest.raises(ValueError):
            s.setsockopt(zmq.RCVHWM, -1)

        assert s.getsockopt(zmq.SNDHWM) == 64
        assert s.getsockopt(zmq.RCVHWM) == 32
    finally:
        s.close()
        ctx.term()


def test_identity_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.IDENTITY, b"my-id")
        assert s.getsockopt(zmq.IDENTITY) == b"my-id"
    finally:
        s.close()
        ctx.term()


def test_router_mandatory():
    ctx = zmq.Context()
    s = ctx.socket(zmq.ROUTER)
    try:
        s.setsockopt(zmq.ROUTER_MANDATORY, 1)
        assert s.getsockopt(zmq.ROUTER_MANDATORY) == 1
    finally:
        s.close()
        ctx.term()


@pytest.mark.parametrize("module", [zmq, zmq_async], ids=["sync", "asyncio"])
async def test_maxmsgsize_limits_each_frame(tcp_endpoint, module):
    limit = 100
    fits, too_long = b"x" * limit, b"x" * (limit + 1)
    with module.Context() as ctx, ctx.socket(zmq.PULL) as pull:
        pull.maxmsgsize = limit
        pull.rcvtimeo = 5000
        pull.bind(tcp_endpoint)
        with ctx.socket(zmq.PUSH) as push, ctx.socket(zmq.PUSH) as other:
            for sock in (push, other):
                sock.linger = 0
                sock.connect(pull.getsockopt_string(zmq.LAST_ENDPOINT))

            for message in ([fits], [fits, fits]):
                push.send_multipart(message)
                received = pull.recv_multipart()
                assert (await received if module is zmq_async else received) == message

            other.send(too_long)
            ready = pull.poll(100)
            assert not (await ready if module is zmq_async else ready)


def test_type_is_readonly():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.TYPE) == zmq.PUSH
        with pytest.raises(zmq.ZMQError):
            s.setsockopt(zmq.TYPE, zmq.PULL)
    finally:
        s.close()
        ctx.term()


# Group B: wrapper-only.


def test_rcvtimeo_raises_eagain():
    ctx = zmq.Context()
    s = ctx.socket(zmq.PULL)
    s.bind(f"inproc://timeout-{id(s)}")
    s.setsockopt(zmq.RCVTIMEO, 50)  # 50 ms
    try:
        t0 = time.monotonic()
        with pytest.raises(zmq.ZMQError) as excinfo:
            s.recv()
        elapsed = time.monotonic() - t0
        assert excinfo.value.errno is not None
        # Timed out promptly (within an order of magnitude of the budget).
        assert elapsed < 1.0
    finally:
        s.close()
        ctx.term()


def test_huge_rcvtimeo_receives_late_message():
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    push = ctx.socket(zmq.PUSH)
    endpoint = f"inproc://huge-timeout-{id(pull)}"
    try:
        pull.bind(endpoint)
        push.connect(endpoint)
        pull.setsockopt(zmq.RCVTIMEO, 2**63 - 1)

        thread = threading.Thread(
            target=lambda: (time.sleep(0.02), push.send(b"late")),
            daemon=True,
        )
        thread.start()
        assert pull.recv() == b"late"
        thread.join(timeout=1)
    finally:
        push.close()
        pull.close()
        ctx.term()


def test_ipv6_accepted_as_noop():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.IPV6, 0)
    finally:
        s.close()
        ctx.term()


@pytest.mark.parametrize("after_bind", [False, True])
def test_immediate_sends_only_to_connected_peers(tcp_endpoint, after_bind):
    with zmq.Context() as ctx, ctx.socket(zmq.PULL) as pull:
        push = ctx.socket(zmq.PUSH)
        push.linger = 0
        assert push.immediate == 0
        if after_bind:
            push.bind(tcp_endpoint)
        push.immediate = 1
        assert push.immediate == 1
        push.connect("tcp://127.0.0.1:1")  # nobody is there
        assert not push.poll(0, zmq.POLLOUT)
        with pytest.raises(zmq.Again):
            push.send(b"for nobody", zmq.NOBLOCK)

        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        for number in range(10):
            push.send(b"%d" % number)
        assert [pull.recv() for _ in range(10)] == [b"%d" % n for n in range(10)]
        push.close()


@pytest.mark.asyncio
async def test_immediate_of_an_asyncio_socket(tcp_endpoint):
    with zmq_async.Context() as ctx, ctx.socket(zmq.PULL) as pull:
        push = ctx.socket(zmq.PUSH)
        push.linger = 0
        push.immediate = 1
        push.connect("tcp://127.0.0.1:1")
        pull.bind(tcp_endpoint)
        push.connect(pull.last_endpoint)
        for number in range(10):
            await push.send(b"%d" % number)
        for number in range(10):
            assert await asyncio.wait_for(pull.recv(), 5) == b"%d" % number
        push.close()


def test_probe_router_announces_the_peer(tcp_endpoint):
    with (
        zmq.Context() as ctx,
        ctx.socket(zmq.ROUTER) as router,
        ctx.socket(zmq.DEALER) as dealer,
    ):
        router.bind(tcp_endpoint)
        dealer.probe_router = 1
        assert dealer.probe_router == 1
        dealer.identity = b"dealer"
        dealer.connect(router.last_endpoint)
        assert router.recv_multipart() == [b"dealer", b""]
        router.send_multipart([b"dealer", b"welcome"])
        assert dealer.recv() == b"welcome"


@pytest.mark.parametrize("handover", [0, 1])
def test_router_handover(tcp_endpoint, handover):
    with (
        zmq.Context() as ctx,
        ctx.socket(zmq.ROUTER) as router,
        ctx.socket(zmq.DEALER) as first,
        ctx.socket(zmq.DEALER) as second,
    ):
        first.linger = second.linger = 0
        router.router_handover = handover
        assert router.router_handover == handover
        router.bind(tcp_endpoint)
        for dealer in (first, second):
            dealer.identity = b"same"
        first.connect(router.last_endpoint)
        first.send(b"first")
        assert router.recv_multipart() == [b"same", b"first"]
        second.connect(router.last_endpoint)
        second.send(b"second")
        router.rcvtimeo = 5000 if handover else 200
        if handover:
            assert router.recv_multipart() == [b"same", b"second"]
        else:
            with pytest.raises(zmq.Again):
                router.recv_multipart()
        router.send_multipart([b"same", b"reply"])
        assert (second if handover else first).recv() == b"reply"


@pytest.mark.parametrize("asynchronous", [False, True])
def test_a_relaxed_req_can_ask_again(tcp_endpoint, asynchronous):
    """REQ_CORRELATE drops the late reply to the first request."""
    with (
        zmq.Context() as ctx,
        zmq_async.Context() as async_ctx,
        ctx.socket(zmq.ROUTER) as router,
    ):
        router.bind(tcp_endpoint)
        req = (async_ctx if asynchronous else ctx).socket(zmq.REQ)
        req.req_relaxed = 1
        req.connect(router.last_endpoint)
        req.req_correlate = 1  # counts after the connect too
        assert (req.req_relaxed, req.req_correlate) == (1, 1)

        requests = []
        for body in (b"1", b"2"):
            req.send(body)
            requests.append(router.recv_multipart())
            assert requests[-1][-2:] == [b"", body]
        for request in requests:
            router.send_multipart([*request[:-1], b"re " + request[-1]])

        reply = asyncio.run(_receive(req)) if asynchronous else req.recv()
        assert reply == b"re 2"
        req.close()


async def _receive(sock):
    return await asyncio.wait_for(sock.recv(), 5)


# Group C: TCP keepalive.


def test_tcp_keepalive_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.TCP_KEEPALIVE, 1)
        s.setsockopt(zmq.TCP_KEEPALIVE_IDLE, 30)
        s.setsockopt(zmq.TCP_KEEPALIVE_INTVL, 5)
        s.setsockopt(zmq.TCP_KEEPALIVE_CNT, 3)
        assert s.getsockopt(zmq.TCP_KEEPALIVE) == 1
        assert s.getsockopt(zmq.TCP_KEEPALIVE_IDLE) == 30
        assert s.getsockopt(zmq.TCP_KEEPALIVE_INTVL) == 5
        assert s.getsockopt(zmq.TCP_KEEPALIVE_CNT) == 3
    finally:
        s.close()
        ctx.term()


def test_tcp_keepalive_disabled():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.TCP_KEEPALIVE, 0)
        assert s.getsockopt(zmq.TCP_KEEPALIVE) == 0
    finally:
        s.close()
        ctx.term()


def test_tcp_keepalive_knobs_leave_the_mode_alone():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.TCP_KEEPALIVE_IDLE, 30)
        assert s.getsockopt(zmq.TCP_KEEPALIVE) == -1
        s.setsockopt(zmq.TCP_KEEPALIVE, 0)
        s.setsockopt(zmq.TCP_KEEPALIVE_CNT, 3)
        assert s.getsockopt(zmq.TCP_KEEPALIVE) == 0
        assert s.getsockopt(zmq.TCP_KEEPALIVE_IDLE) == 30
        assert s.getsockopt(zmq.TCP_KEEPALIVE_INTVL) == -1
        assert s.getsockopt(zmq.TCP_KEEPALIVE_CNT) == 3
    finally:
        s.close()
        ctx.term()


def test_tcp_maxrt_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.TCP_MAXRT) == 0
        s.setsockopt(zmq.TCP_MAXRT, 1500)
        assert s.getsockopt(zmq.TCP_MAXRT) == 1500
        with pytest.raises(ValueError):
            s.setsockopt(zmq.TCP_MAXRT, -1)
        assert s.getsockopt(zmq.TCP_MAXRT) == 1500
    finally:
        s.close()
        ctx.term()


def test_backlog_round_trip():
    ctx = zmq.Context()
    s = ctx.socket(zmq.PULL)
    try:
        assert s.getsockopt(zmq.BACKLOG) == 1024
        s.setsockopt(zmq.BACKLOG, 4096)
        assert s.getsockopt(zmq.BACKLOG) == 4096
        assert s.backlog == 4096
        with pytest.raises(ValueError):
            s.setsockopt(zmq.BACKLOG, -1)
        port = s.bind_to_random_port("tcp://127.0.0.1")
        assert port > 0
    finally:
        s.close()
        ctx.term()


# Group C "not implemented" raises ZMQError.


def test_unsupported_options_raise():
    ctx, s = _push()
    try:
        with pytest.raises(zmq.ZMQError):
            s.setsockopt(zmq.AFFINITY, 1)
    finally:
        s.close()
        ctx.term()


# Group D: newly readable options (Phase 4).


def test_reconnect_ivl_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.RECONNECT_IVL, 500)
        assert s.getsockopt(zmq.RECONNECT_IVL) == 500
    finally:
        s.close()
        ctx.term()


def test_reconnect_stop_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.RECONNECT_STOP, 1)
        assert s.getsockopt(zmq.RECONNECT_STOP) == 1
        s.setsockopt(zmq.RECONNECT_STOP, 0)
        assert s.getsockopt(zmq.RECONNECT_STOP) == 0
    finally:
        s.close()
        ctx.term()


def test_zero_reconnect_ivl_max_turns_backoff_off():
    # libzmq treats a zero maximum as fixed-interval reconnects.
    ctx, s = _push()
    try:
        s.setsockopt(zmq.RECONNECT_IVL, 100)
        s.setsockopt(zmq.RECONNECT_IVL_MAX, 0)
        s.connect("tcp://127.0.0.1:1")
    finally:
        s.close(linger=0)
        ctx.term()


def test_heartbeat_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.HEARTBEAT_IVL, 1000)
        s.setsockopt(zmq.HEARTBEAT_TTL, 3000)
        s.setsockopt(zmq.HEARTBEAT_TIMEOUT, 5000)
        assert s.getsockopt(zmq.HEARTBEAT_IVL) == 1000
        assert s.getsockopt(zmq.HEARTBEAT_TTL) == 3000
        assert s.getsockopt(zmq.HEARTBEAT_TIMEOUT) == 5000
    finally:
        s.close()
        ctx.term()


def test_conflate_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.CONFLATE, 1)
        assert s.getsockopt(zmq.CONFLATE) == 1
    finally:
        s.close()
        ctx.term()


def test_xpub_verbose_options_round_trip_as_in_libzmq():
    ctx = zmq.Context()
    s = ctx.socket(zmq.XPUB)
    try:
        s.setsockopt(zmq.XPUB_VERBOSER, 1)
        assert (s.getsockopt(zmq.XPUB_VERBOSE), s.getsockopt(zmq.XPUB_VERBOSER)) == (
            1,
            1,
        )
        s.setsockopt(zmq.XPUB_VERBOSE, 1)
        assert (s.getsockopt(zmq.XPUB_VERBOSE), s.getsockopt(zmq.XPUB_VERBOSER)) == (
            1,
            0,
        )
    finally:
        s.close()
        ctx.term()


def test_handshake_ivl_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.HANDSHAKE_IVL) == 10_000
        s.setsockopt(zmq.HANDSHAKE_IVL, 2000)
        assert s.getsockopt(zmq.HANDSHAKE_IVL) == 2000
    finally:
        s.close()
        ctx.term()


# Group E: SNDBUF / RCVBUF round-trip.


def test_sndbuf_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.SNDBUF, 65536)
        assert s.getsockopt(zmq.SNDBUF) == 65536
    finally:
        s.close()
        ctx.term()


def test_rcvbuf_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.RCVBUF, 32768)
        assert s.getsockopt(zmq.RCVBUF) == 32768
    finally:
        s.close()
        ctx.term()


# Group F: PLAIN auth option round-trip.


def test_plain_options_round_trip():
    ctx, s = _push()
    try:
        s.setsockopt(zmq.PLAIN_SERVER, 1)
        assert s.getsockopt(zmq.PLAIN_SERVER) == 1
        s.setsockopt(zmq.PLAIN_USERNAME, b"admin")
        assert s.getsockopt(zmq.PLAIN_USERNAME) == b"admin"
        s.setsockopt(zmq.PLAIN_PASSWORD, b"secret")
        assert s.getsockopt(zmq.PLAIN_PASSWORD) == b"secret"
    finally:
        s.close()
        ctx.term()


def test_an_option_can_run_python_code(run_script):
    run_script("""
import threading, time
import pyomq as zmq

class Number:
    def __index__(self):
        started.set()
        time.sleep(0.2)  # the other thread runs
        return 7

def look():
    started.wait()
    sock.getsockopt(zmq.RCVTIMEO)

started = threading.Event()
with zmq.Context() as ctx, ctx.socket(zmq.PULL) as sock:
    thread = threading.Thread(target=look)
    thread.start()
    sock.setsockopt(zmq.RCVTIMEO, Number())
    thread.join()
    assert sock.rcvtimeo == 7
""")


def test_mechanism_follows_the_options():
    with (
        zmq.Context() as ctx,
        ctx.socket(zmq.PULL) as null,
        ctx.socket(zmq.PULL) as plain,
        ctx.socket(zmq.PUSH) as curve,
    ):
        assert null.mechanism == zmq.NULL
        plain.plain_server = 1
        assert plain.mechanism == zmq.PLAIN
        curve.curve_serverkey = b"x" * 40
        assert curve.mechanism == zmq.CURVE


# Group G: no-op options don't raise.


def test_noop_options_accepted():
    ctx, s = _push()
    try:
        for opt in (
            zmq.RATE,
            zmq.CONNECT_TIMEOUT,
            zmq.RECOVERY_IVL,
        ):
            s.setsockopt(opt, 0)
    finally:
        s.close()
        ctx.term()


def test_has_feature():
    assert zmq.has("ipc") is True
    assert zmq.has("inproc") is True
    assert zmq.has("pgm") is False
    assert isinstance(zmq.has("curve"), bool)
    assert isinstance(zmq.has("lz4"), bool)
    assert zmq.has("zstd") is True
    assert isinstance(zmq.has("plain"), bool)
    assert zmq.has("gssapi") is False
    assert zmq.has("INPROC") is True


# Group H: omq-specific options.


def test_on_mute_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_ON_MUTE) == zmq.OMQ_ON_MUTE_BLOCK
        s.setsockopt(zmq.OMQ_ON_MUTE, zmq.OMQ_ON_MUTE_DROP_NEWEST)
        assert s.getsockopt(zmq.OMQ_ON_MUTE) == zmq.OMQ_ON_MUTE_DROP_NEWEST
        s.setsockopt(zmq.OMQ_ON_MUTE, zmq.OMQ_ON_MUTE_DROP_OLDEST)
        assert s.getsockopt(zmq.OMQ_ON_MUTE) == zmq.OMQ_ON_MUTE_DROP_OLDEST
        s.setsockopt(zmq.OMQ_ON_MUTE, zmq.OMQ_ON_MUTE_BLOCK)
        assert s.getsockopt(zmq.OMQ_ON_MUTE) == zmq.OMQ_ON_MUTE_BLOCK
    finally:
        s.close()
        ctx.term()


def test_on_mute_rejects_invalid():
    ctx, s = _push()
    try:
        with pytest.raises((zmq.ZMQError, ValueError)):
            s.setsockopt(zmq.OMQ_ON_MUTE, 99)
    finally:
        s.close()
        ctx.term()

        ctx.term()


def test_compression_dict_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_COMPRESSION_DICT) == b""
        d = b"my-dict-bytes-1234"
        s.setsockopt(zmq.OMQ_COMPRESSION_DICT, d)
        assert s.getsockopt(zmq.OMQ_COMPRESSION_DICT) == d
        s.setsockopt(zmq.OMQ_COMPRESSION_DICT, b"")
        assert s.getsockopt(zmq.OMQ_COMPRESSION_DICT) == b""
    finally:
        s.close()
        ctx.term()


def test_compression_level_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_COMPRESSION_LEVEL) == 0
        s.setsockopt(zmq.OMQ_COMPRESSION_LEVEL, 1)
        assert s.getsockopt(zmq.OMQ_COMPRESSION_LEVEL) == 1
        s.compression_level = 3
        assert s.compression_level == 3
    finally:
        s.close()
        ctx.term()


def test_compression_level_rejects_invalid():
    ctx, s = _push()
    try:
        for level in (-8, 5):
            with pytest.raises((zmq.ZMQError, ValueError)):
                s.setsockopt(zmq.OMQ_COMPRESSION_LEVEL, level)
    finally:
        s.close()
        ctx.term()


def test_compression_dict_rejects_oversize():
    ctx, s = _push()
    try:
        oversize = b"\x00" * (8 * 1024 + 1)
        with pytest.raises((zmq.ZMQError, ValueError)):
            s.setsockopt(zmq.OMQ_COMPRESSION_DICT, oversize)
    finally:
        s.close()
        ctx.term()


def test_compression_auto_train_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_COMPRESSION_AUTO_TRAIN) == 0
        s.setsockopt(zmq.OMQ_COMPRESSION_AUTO_TRAIN, 1)
        assert s.getsockopt(zmq.OMQ_COMPRESSION_AUTO_TRAIN) == 1
        s.setsockopt(zmq.OMQ_COMPRESSION_AUTO_TRAIN, 0)
        assert s.getsockopt(zmq.OMQ_COMPRESSION_AUTO_TRAIN) == 0
    finally:
        s.close()
        ctx.term()


def test_max_message_parts_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_MAX_MESSAGE_PARTS) == 65536
        s.setsockopt(zmq.OMQ_MAX_MESSAGE_PARTS, 8)
        assert s.getsockopt(zmq.OMQ_MAX_MESSAGE_PARTS) == 8
        s.max_message_parts = -1  # no limit
        assert s.max_message_parts == -1
    finally:
        s.close()
        ctx.term()


def test_default_part_limit_admits_a_1025_part_message():
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    push = ctx.socket(zmq.PUSH)
    try:
        pull.setsockopt(zmq.RCVTIMEO, 5000)
        port = pull.bind_to_random_port("tcp://127.0.0.1")
        push.connect(f"tcp://127.0.0.1:{port}")
        parts = [str(i).encode() for i in range(1025)]
        push.send_multipart(parts)
        assert pull.recv_multipart() == parts
    finally:
        push.close()
        pull.close()
        ctx.term()


def test_max_message_parts_rejects_zero():
    ctx, s = _push()
    try:
        with pytest.raises(ValueError):
            s.setsockopt(zmq.OMQ_MAX_MESSAGE_PARTS, 0)
        assert s.getsockopt(zmq.OMQ_MAX_MESSAGE_PARTS) == 65536
    finally:
        s.close()
        ctx.term()


def test_max_peer_subscriptions_round_trip():
    ctx, s = _push()
    try:
        assert s.getsockopt(zmq.OMQ_MAX_PEER_SUBSCRIPTIONS) == 65536
        s.setsockopt(zmq.OMQ_MAX_PEER_SUBSCRIPTIONS, 0)
        assert s.getsockopt(zmq.OMQ_MAX_PEER_SUBSCRIPTIONS) == 0
        s.max_peer_subscriptions = 16
        assert s.max_peer_subscriptions == 16
        s.max_peer_subscriptions = -1  # no limit
        assert s.max_peer_subscriptions == -1
    finally:
        s.close()
        ctx.term()


@pytest.mark.parametrize("identity", [b"\x00reserved", b"x" * 256])
def test_identity_rejects_invalid_value_without_overwriting(identity):
    ctx, sock = _push()
    try:
        sock.identity = b"valid\x00suffix"
        with pytest.raises(ValueError):
            sock.identity = identity
        assert sock.identity == b"valid\x00suffix"
        sock.identity = b"x" * 255
        assert sock.identity == b"x" * 255
    finally:
        sock.close(linger=0)
        ctx.term()
