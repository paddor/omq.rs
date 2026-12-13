"""Message, Frame, MessageTracker compat classes."""

import struct
from threading import Event

import pyomq as zmq
import pytest


def test_message_bytes_property():
    m = zmq.Message(b"hello")
    assert m.bytes == b"hello"


def test_message_buffer_property():
    m = zmq.Message(b"world")
    view = m.buffer
    assert isinstance(view, memoryview)
    assert not view.readonly
    assert view.obj is m
    assert view.format == "B"
    assert view.itemsize == 1
    assert bytes(view) == b"world"


def test_message_memoryview_direct():
    m = zmq.Message(b"direct")
    view = memoryview(m)
    assert not view.readonly
    assert view.obj is m
    assert view.format == "B"
    assert view.itemsize == 1
    assert bytes(view) == b"direct"


def test_message_memoryview_keeps_frame_alive():
    m = zmq.Message(b"owned")
    view = memoryview(m)
    del m
    assert bytes(view) == b"owned"


def test_message_bytes_conversion():
    m = zmq.Message(b"test")
    assert not isinstance(m, bytes)
    assert bytes(m) == b"test"


def test_frame_alias():
    assert zmq.Frame is zmq.Message


def test_message_default_empty():
    m = zmq.Message()
    assert bytes(m) == b""


def test_message_tracker_done():
    t = zmq.MessageTracker()
    assert t.done is True
    t.wait()


def test_message_tracker_pending():
    t = zmq.MessageTracker(Event())
    assert t.done is False
    try:
        t.wait(0)
        assert False, "should have raised NotDone"
    except zmq.NotDone:
        pass


def test_isinstance_sync_socket():
    ctx = zmq.Context()
    s = ctx.socket(zmq.PUSH)
    try:
        assert isinstance(s, zmq.Socket)
    finally:
        s.close()
        ctx.term()


def test_isinstance_async_socket():
    import pyomq.asyncio as zmq_async

    ctx = zmq_async.Context()
    s = ctx.socket(zmq.PUSH)
    try:
        assert isinstance(s, zmq.Socket)
    finally:
        s.close()


def test_copied_frame_views_write_the_frame():
    m = zmq.Frame(b"hello")
    view = memoryview(m)
    view[0] = ord("j")
    assert m.bytes == b"jello"


def test_zero_copy_frame_copies_its_source_for_a_writable_view():
    data = b"x" * 100_000
    frame = zmq.Frame(data, copy=False)
    view = memoryview(frame)
    assert view.readonly

    struct.pack_into("B", frame, 0, 1)
    assert frame.bytes[:2] == b"\x01x"
    assert data == b"x" * 100_000
    assert view[0] == ord("x")
    assert not memoryview(frame).readonly


def _pair(ctx, endpoint):
    pull = ctx.socket(zmq.PULL)
    push = ctx.socket(zmq.PUSH)
    pull.bind(endpoint)
    push.connect(pull.last_endpoint)
    for sock in (pull, push):
        sock.rcvtimeo = 5000
        sock.sndtimeo = 5000
    return push, pull


@pytest.mark.parametrize("size", [16, 1000, 64 * 1024, 512 * 1024])
@pytest.mark.parametrize("scheme", ["tcp", "inproc"])
def test_received_frames_give_numpy_writable_arrays(scheme, size, request):
    np = pytest.importorskip("numpy")
    endpoint = (
        "tcp://127.0.0.1:0" if scheme == "tcp" else f"inproc://{request.node.name}"
    )
    with zmq.Context() as ctx:
        push, pull = _pair(ctx, endpoint)
        with push, pull:
            push.send_multipart([b"\x05" * size, b"\x06" * size])
            frames = pull.recv_multipart(copy=False)

            for frame, fill in zip(frames, (5, 6)):
                array = np.frombuffer(frame, dtype=np.uint8)
                assert array.flags.writeable
                array[0] = 7
                assert frame.bytes[:2] == bytes([7, fill])
                assert np.shares_memory(array, np.frombuffer(frame, dtype=np.uint8))


@pytest.mark.parametrize("scheme", ["tcp", "ipc"])
def test_a_large_frame_owns_its_receive_buffer(scheme, tcp_endpoint, ipc_endpoint):
    with zmq.Context() as ctx:
        push, pull = _pair(ctx, tcp_endpoint if scheme == "tcp" else ipc_endpoint)
        with push, pull:
            push.send(b"\x01" * (512 * 1024))
            frame = pull.recv(copy=False)
            assert not memoryview(frame).readonly


@pytest.mark.parametrize("scheme", ["tcp", "inproc"])
def test_sending_a_frame_keeps_the_bytes_of_its_send(scheme, request):
    np = pytest.importorskip("numpy")
    endpoint = (
        "tcp://127.0.0.1:0" if scheme == "tcp" else f"inproc://{request.node.name}"
    )
    with zmq.Context() as ctx:
        push, pull = _pair(ctx, endpoint)
        with push, pull:
            frame = zmq.Frame(b"a" * 100_000, copy=True)
            push.send(frame, copy=False)
            np.frombuffer(frame, dtype=np.uint8)[0] = ord("b")
            assert pull.recv() == b"a" * 100_000

            array = np.frombuffer(frame, dtype=np.uint8)
            push.send(frame, copy=False)
            array[1] = ord("c")
            assert pull.recv() == b"b" + b"a" * 99_999
            assert frame.bytes[:3] == b"bca"
