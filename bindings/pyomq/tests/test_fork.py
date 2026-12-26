"""Verify sockets re-materialize correctly after fork."""

import os
import select
import sys
import time

import pyomq as zmq
import pytest

pytestmark = pytest.mark.filterwarnings(
    "ignore:This process .* is multi-threaded, use of fork:DeprecationWarning"
)
pytestmark = [
    pytestmark,
    pytest.mark.skipif(os.name == "nt", reason="fork is Unix-only"),
    pytest.mark.skipif(
        sys.platform == "darwin",
        reason="macOS does not reliably fork after Rust runtime threads exist",
    ),
]

FORK_TIMEOUT_MS = 5_000
FORK_TIMEOUT_S = FORK_TIMEOUT_MS / 1_000


def _waitpid_timeout(pid):
    """Reap a child, killing it if the forked operation wedges."""
    deadline = time.monotonic() + FORK_TIMEOUT_S
    while time.monotonic() < deadline:
        waited, status = os.waitpid(pid, os.WNOHANG)  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
        if waited == pid:
            if os.waitstatus_to_exitcode(status) != 0:
                pytest.fail("forked child exited with an error")
            return status
        time.sleep(0.01)
    os.kill(pid, 9)
    os.waitpid(pid, 0)
    pytest.fail("forked child did not exit before timeout")


def _child_recv(ep, result_fd):
    """Run in forked child: connect, recv one message, write result."""
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    pull.connect(ep)
    pull.setsockopt(zmq.RCVTIMEO, FORK_TIMEOUT_MS)
    msg = pull.recv()
    os.write(result_fd, msg)
    pull.close()
    os._exit(0)


def test_socket_works_after_fork():
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    push.setsockopt(zmq.SNDTIMEO, FORK_TIMEOUT_MS)
    push.bind("tcp://127.0.0.1:0")
    ep = push.last_endpoint

    r, w = os.pipe()
    pid = os.fork()  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
    if pid == 0:
        os.close(r)
        _child_recv(ep, w)
    else:
        os.close(w)
        try:
            time.sleep(0.1)
            push.send(b"after-fork")
            ready, _, _ = select.select([r], [], [], FORK_TIMEOUT_S)
            if not ready:
                pytest.fail("forked child did not receive before timeout")
            data = os.read(r, 1024)
        finally:
            try:
                _waitpid_timeout(pid)
            finally:
                os.close(r)
                push.close()
        assert data == b"after-fork"


def test_pre_materialized_socket_works_after_fork():
    """Socket materialized before fork gets fresh state in child."""
    ctx = zmq.Context()
    push = ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    push.setsockopt(zmq.SNDTIMEO, FORK_TIMEOUT_MS)
    pull.setsockopt(zmq.RCVTIMEO, FORK_TIMEOUT_MS)
    pull.bind("tcp://127.0.0.1:0")
    ep = pull.last_endpoint
    push.connect(ep)

    # Materialize by sending a message before fork.
    push.send(b"pre-fork")
    assert pull.recv() == b"pre-fork"

    r, w = os.pipe()
    ack_r, ack_w = os.pipe()
    pid = os.fork()  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
    if pid == 0:
        os.close(r)
        # Child: the parent's push socket is stale. Create a fresh one.
        child_ctx = zmq.Context()
        child_push = child_ctx.socket(zmq.PUSH)
        child_push.setsockopt(zmq.SNDTIMEO, FORK_TIMEOUT_MS)
        child_push.connect(ep)
        child_push.send(b"child-msg")
        os.write(w, b"s")
        os.read(ack_r, 1)
        os.close(ack_r)
        child_push.close()
        os._exit(0)
    else:
        os.close(w)
        os.close(ack_r)
        try:
            ready, _, _ = select.select([r], [], [], FORK_TIMEOUT_S)
            if not ready:
                pytest.fail("forked child did not send before timeout")
            os.read(r, 1)
            msg = pull.recv()
        finally:
            os.write(ack_w, b"a")
            os.close(ack_w)
            try:
                _waitpid_timeout(pid)
            finally:
                os.close(r)
                push.close()
                pull.close()
        assert msg == b"child-msg"


def test_child_leaves_the_fd_of_its_parent_alone():
    ctx = zmq.Context()
    push, pull = ctx.socket(zmq.PUSH), ctx.socket(zmq.PULL)
    try:
        push.bind("tcp://127.0.0.1:0")
        pull.connect(push.last_endpoint)
        fd = pull.getsockopt(zmq.FD)
        push.send(b"for the parent")
        assert select.select([fd], [], [], FORK_TIMEOUT_S)[0]

        pid = os.fork()  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
        if pid == 0:
            # Both processes share the descriptor behind this number.
            pull.getsockopt(zmq.EVENTS)
            os._exit(0 if pull.getsockopt(zmq.FD) != fd else 1)
        _waitpid_timeout(pid)
        assert select.select([fd], [], [], 0)[0]
        assert pull.recv(zmq.NOBLOCK) == b"for the parent"
    finally:
        push.close(linger=0)
        pull.close(linger=0)


def test_child_does_not_take_up_an_endpoint_that_was_left():
    ctx, peer_ctx = zmq.Context(), zmq.Context()
    left, used = peer_ctx.socket(zmq.PUSH), peer_ctx.socket(zmq.PUSH)
    pull = ctx.socket(zmq.PULL)
    pull.rcvtimeo = FORK_TIMEOUT_MS
    for push in (left, used):
        push.bind("tcp://127.0.0.1:0")
        pull.connect(push.last_endpoint)
    pull.disconnect(left.last_endpoint)
    # Until it sees that, a send still goes to the old connection.
    deadline = time.monotonic() + FORK_TIMEOUT_S
    while left.poll(0, zmq.POLLOUT) and time.monotonic() < deadline:
        time.sleep(0.01)

    pid = os.fork()  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
    if pid == 0:
        try:
            os._exit(pull.recv() != b"used")
        finally:
            os._exit(1)
    try:
        # The child is the only one that reads, and it would connect to both.
        pull.close()
        with pytest.raises(zmq.Again):
            left.sndtimeo = 300
            left.send(b"left")
        used.send(b"used")
        _waitpid_timeout(pid)
    finally:
        peer_ctx.destroy(linger=0)
        ctx.term()


def test_child_does_not_bind_an_endpoint_that_was_left():
    with zmq.Context() as ctx, zmq.Context() as other_ctx:
        pull, other = ctx.socket(zmq.PULL), other_ctx.socket(zmq.PULL)
        pull.rcvtimeo = 10
        pull.bind("tcp://127.0.0.1:0")
        endpoint = pull.last_endpoint
        pull.unbind(endpoint)
        other.bind(endpoint)

        pid = os.fork()  # ty: ignore[missing-attribute, unused-ignore-comment, unused-ignore-comment]
        if pid == 0:
            try:
                pull.recv()
            except zmq.Again:
                os._exit(0)
            finally:
                os._exit(1)
        _waitpid_timeout(pid)
