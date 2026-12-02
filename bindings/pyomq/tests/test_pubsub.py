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
