"""PUB/SUB and XPUB/XSUB."""

import time

import pyomq as zmq


def test_pub_sub_prefix_filter(tcp_endpoint):
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    sub = ctx.socket(zmq.SUB)
    try:
        pub.bind(tcp_endpoint)
        ep = pub.last_endpoint
        sub.connect(ep)
        sub.setsockopt(zmq.SUBSCRIBE, b"weather/")
        # PUB/SUB has no built-in handshake; give the SUBSCRIBE a moment
        # to propagate.
        time.sleep(0.2)
        pub.send(b"sports/score-12")  # filtered
        pub.send(b"weather/sunny")  # delivered
        pub.send(b"weather/rain")  # delivered
        sub.setsockopt(zmq.RCVTIMEO, 500)
        got = [sub.recv() for _ in range(2)]
        assert got == [b"weather/sunny", b"weather/rain"]
    finally:
        pub.close()
        sub.close()
        ctx.term()


def test_unsubscribe_drops_topic(tcp_endpoint):
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    sub = ctx.socket(zmq.SUB)
    try:
        pub.bind(tcp_endpoint)
        ep = pub.last_endpoint
        sub.connect(ep)
        sub.setsockopt(zmq.SUBSCRIBE, b"a")
        sub.setsockopt(zmq.SUBSCRIBE, b"b")
        time.sleep(0.1)
        sub.setsockopt(zmq.UNSUBSCRIBE, b"a")
        time.sleep(0.1)
        pub.send(b"a-one")  # filtered
        pub.send(b"b-two")  # delivered
        sub.setsockopt(zmq.RCVTIMEO, 500)
        assert sub.recv() == b"b-two"
    finally:
        pub.close()
        sub.close()
        ctx.term()


def test_subscribe_helpers_accept_str_prefixes(tcp_endpoint):
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    sub = ctx.socket(zmq.SUB)
    try:
        pub.bind(tcp_endpoint)
        ep = pub.last_endpoint
        sub.connect(ep)
        sub.subscribe("weather/")
        time.sleep(0.2)
        sub.unsubscribe("weather/")
        sub.subscribe("")
        time.sleep(0.2)
        # pub.send(b"weather/sunny")
        pub.send(b"sports/score-12")
        # sub.setsockopt(zmq.RCVTIMEO, 500)
        assert sub.recv() == b"sports/score-12"
    finally:
        pub.close()
        sub.close()
        ctx.term()


def test_subscribe_before_bind_reaches_connecting_pub(tcp_endpoint):
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    sub = ctx.socket(zmq.SUB)
    try:
        sub.setsockopt(zmq.SUBSCRIBE, b"weather/")
        sub.bind(tcp_endpoint)
        pub.connect(sub.last_endpoint)
        time.sleep(0.2)
        pub.send(b"sports/score-12")  # filtered
        pub.send(b"weather/sunny")  # delivered
        sub.setsockopt(zmq.RCVTIMEO, 500)
        assert sub.recv() == b"weather/sunny"
    finally:
        pub.close()
        sub.close()
        ctx.term()


def test_later_connect_does_not_subscribe_again(tcp_endpoint):
    ctx = zmq.Context()
    pub = ctx.socket(zmq.PUB)
    other = ctx.socket(zmq.PUB)
    sub = ctx.socket(zmq.SUB)
    try:
        pub.bind(tcp_endpoint)
        other.bind(tcp_endpoint)
        sub.connect(pub.last_endpoint)
        sub.setsockopt(zmq.SUBSCRIBE, b"a")
        sub.connect(other.last_endpoint)
        time.sleep(0.2)
        sub.setsockopt(zmq.UNSUBSCRIBE, b"a")
        sub.setsockopt(zmq.SUBSCRIBE, b"b")
        time.sleep(0.2)
        pub.send(b"a-one")  # filtered
        pub.send(b"b-two")  # delivered
        sub.setsockopt(zmq.RCVTIMEO, 500)
        assert sub.recv() == b"b-two"
    finally:
        pub.close()
        other.close()
        sub.close()
        ctx.term()


def _xpub_with_two_subs(ctx, tcp_endpoint, verbose):
    xpub = ctx.socket(zmq.XPUB)
    xpub.setsockopt(zmq.XPUB_VERBOSE, verbose)
    xpub.setsockopt(zmq.RCVTIMEO, 2000)
    xpub.bind(tcp_endpoint)
    subs = [ctx.socket(zmq.SUB) for _ in range(2)]
    for sub in subs:
        sub.connect(xpub.last_endpoint)
    return xpub, subs


def test_xpub_reports_a_prefixs_first_subscribe_and_last_cancel(tcp_endpoint):
    ctx = zmq.Context()
    xpub, (a, b) = _xpub_with_two_subs(ctx, tcp_endpoint, 0)
    try:
        a.setsockopt(zmq.SUBSCRIBE, b"news")
        assert xpub.recv() == b"\x01news"
        # One peer's commands arrive in order: its "b" shows that its
        # "news" was not reported.
        b.setsockopt(zmq.SUBSCRIBE, b"news")
        b.setsockopt(zmq.SUBSCRIBE, b"b")
        assert xpub.recv() == b"\x01b"
        a.setsockopt(zmq.UNSUBSCRIBE, b"news")
        b.setsockopt(zmq.UNSUBSCRIBE, b"news")
        assert xpub.recv() == b"\x00news"
    finally:
        for s in (a, b, xpub):
            s.close()
        ctx.term()


def test_xpub_verbose_reports_every_subscribe(tcp_endpoint):
    ctx = zmq.Context()
    xpub, (a, b) = _xpub_with_two_subs(ctx, tcp_endpoint, 1)
    try:
        a.setsockopt(zmq.SUBSCRIBE, b"news")
        assert xpub.recv() == b"\x01news"
        b.setsockopt(zmq.SUBSCRIBE, b"news")
        assert xpub.recv() == b"\x01news"
    finally:
        for s in (a, b, xpub):
            s.close()
        ctx.term()
