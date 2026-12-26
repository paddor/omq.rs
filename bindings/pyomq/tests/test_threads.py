"""Threads that meet at one socket or context. The GIL must not lock them out."""

import threading

import pyomq as zmq
import pytest


@pytest.mark.parametrize(
    "module, use",
    [
        ("pyomq", "subscribe(b'')"),
        ("pyomq", "poll(0)"),
        ("pyomq", "getsockopt(EVENTS)"),
        ("pyomq.asyncio", "subscribe(b'')"),
        ("pyomq.asyncio", "getsockopt(EVENTS)"),
    ],
)
def test_threads_use_a_new_socket_at_once(run_script, module, use):
    run_script(
        f"""
import threading
from pyomq import EVENTS, SUB
from {module} import Context

def use(sock, barrier):
    barrier.wait()
    sock.{use}

with Context() as ctx:
    for _ in range(50):
        sock = ctx.socket(SUB)
        barrier = threading.Barrier(4)
        threads = [threading.Thread(target=use, args=(sock, barrier)) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        sock.close()
"""
    )


def test_a_socket_closes_during_its_first_use(run_script):
    run_script(
        """
import sys
import threading
import pyomq as zmq

sys.setswitchinterval(1e-5)
errors = []

def use(sock, started):
    started.append(True)
    try:
        sock.connections()
    except zmq.ContextTerminated:
        pass
    except BaseException as error:
        errors.append(error)

with zmq.Context() as ctx:
    for _ in range(300):
        sock = ctx.socket(zmq.DEALER)
        started = []
        thread = threading.Thread(target=use, args=(sock, started))
        thread.start()
        while not started:
            pass
        sock.close()
        thread.join()
assert not errors, errors[0]
"""
    )


@pytest.mark.parametrize("module", ["pyomq", "pyomq.asyncio"])
@pytest.mark.parametrize("end", ["ctx.term()", "ctx.destroy()", "del ctx"])
def test_context_ends_while_a_callback_runs(run_script, module, end):
    """The IO thread that ends needs the GIL for the callback."""
    run_script(
        f"""
import threading
import time
import pyomq
from {module} import Context

public, secret = pyomq.curve_keypair()
entered, leave = threading.Event(), threading.Event()

def admit(peer):
    entered.set()
    leave.wait()
    for _ in range(50):
        time.sleep(0.001)
    return True

ctx = Context()
pull = ctx.socket(pyomq.PULL)
pull.linger = 0
pull.curve_server = 1
pull.curve_publickey, pull.curve_secretkey = public, secret
pull.set_curve_auth(admit)
pull.bind("tcp://127.0.0.1:0")

with pyomq.Context() as other:
    push = other.socket(pyomq.PUSH)
    push.linger = 0
    push.curve_serverkey = public
    push.curve_publickey, push.curve_secretkey = pyomq.curve_keypair()
    push.connect(pull.last_endpoint.decode())
    entered.wait()
    leave.set()
    del pull
    {end}
"""
    )


def test_proxy_ends_with_its_context():
    ctx = zmq.Context()
    front, back = ctx.socket(zmq.PULL), ctx.socket(zmq.PUSH)
    started = threading.Event()
    outcome = []

    def run_proxy():
        started.set()
        try:
            zmq.proxy(front, back)
        except BaseException as error:
            outcome.append(error)

    thread = threading.Thread(target=run_proxy)
    thread.start()
    started.wait()
    ctx.term()
    thread.join(20)
    assert len(outcome) == 1
    assert isinstance(outcome[0], zmq.ContextTerminated)
