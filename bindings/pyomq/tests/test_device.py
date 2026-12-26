"""device() function tests."""

import contextlib
import threading
import time

import pyomq as zmq


def test_device_forwards_messages(tcp_endpoint):
    ctx = zmq.Context()
    frontend = ctx.socket(zmq.PULL)
    backend = ctx.socket(zmq.PUSH)
    sender = ctx.socket(zmq.PUSH)
    receiver = ctx.socket(zmq.PULL)
    try:
        frontend.bind(tcp_endpoint)
        fe_ep = frontend.last_endpoint
        backend.bind("tcp://127.0.0.1:0")
        be_ep = backend.last_endpoint

        sender.connect(fe_ep)
        receiver.connect(be_ep)

        def device():
            with contextlib.suppress(zmq.ContextTerminated):
                zmq.device(zmq.STREAMER, frontend, backend)

        threading.Thread(target=device, daemon=True).start()

        time.sleep(0.1)
        sender.send(b"through-device")
        receiver.setsockopt(zmq.RCVTIMEO, 5000)
        assert receiver.recv() == b"through-device"
    finally:
        sender.close()
        receiver.close()
        frontend.close()
        backend.close()
        ctx.term()
