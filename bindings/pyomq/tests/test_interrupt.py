"""A signal ends a blocking call in the main thread, as in pyzmq."""

import pytest

SETUP = """
import _thread
import signal
import threading
import time
import pyomq as zmq

# A process in the background of a shell script ignores the signal.
signal.signal(signal.SIGINT, signal.default_int_handler)
ctx = zmq.Context()
pull = ctx.socket(zmq.PULL)
pull.bind("tcp://127.0.0.1:0")
push = ctx.socket(zmq.PUSH)
push.bind("tcp://127.0.0.1:0")

def interrupt():
    time.sleep(0.2)
    _thread.interrupt_main()

threading.Thread(target=interrupt).start()
started = time.monotonic()
"""
CALLS = {
    "recv": "pull.recv()",
    "recv with a timeout": "pull.rcvtimeo = 60_000; pull.recv()",
    "send": "push.send(b'x')",
    "send with a timeout": "push.sndtimeo = 60_000; push.send(b'x')",
    "first frame": "push.sndtimeo = 60_000; push.send(b'x', zmq.SNDMORE)",
    "socket poll": "pull.poll()",
    "poll": "p = zmq.Poller(); p.register(pull); p.register(push, zmq.POLLOUT); p.poll()",
    "proxy": "zmq.proxy(pull, push)",
    "monitor": "pull.monitor().recv()",
}


@pytest.mark.parametrize("call", CALLS.values(), ids=CALLS)
def test_signal_ends_a_blocking_call(run_script, call):
    run_script(
        f"""{SETUP}
try:
    {call}
except KeyboardInterrupt:
    pass
else:
    raise AssertionError("returned")

# The sockets go on.
with ctx.socket(zmq.PUSH) as peer:
    peer.connect(pull.last_endpoint)
    peer.send(b"next")
    pull.rcvtimeo = 10_000
    assert pull.recv() == b"next"
with ctx.socket(zmq.PULL) as peer:
    peer.rcvtimeo = push.sndtimeo = 10_000
    peer.connect(push.last_endpoint)
    push.send(b"next")
    assert peer.recv() == b"next"
ctx.destroy(linger=0)
"""
    )


def test_signal_ends_the_wait_for_a_tracker(run_script):
    run_script(
        f"""{SETUP}
push.connect("tcp://127.0.0.1:1")
tracker = push.send(bytes(100_000), copy=False, track=True)
try:
    tracker.wait()
except KeyboardInterrupt:
    ctx.destroy(linger=0)
else:
    raise AssertionError("returned")
"""
    )


def test_signal_handler_that_returns_does_not_end_a_call(run_script):
    run_script(
        """
import signal
import threading
import time
import pyomq as zmq

ctx = zmq.Context()
pull = ctx.socket(zmq.PULL)
pull.bind("inproc://a")
push = ctx.socket(zmq.PUSH)
push.connect("inproc://a")

# Runs while the main thread waits. The thread that sends waits for it.
handled = threading.Event()
signal.signal(signal.SIGINT, lambda *_: handled.set())

def feed():
    time.sleep(0.2)
    signal.raise_signal(signal.SIGINT)
    assert handled.wait(10)
    push.send(b"x")

threading.Thread(target=feed).start()
assert pull.recv() == b"x"
ctx.destroy(linger=0)
"""
    )
