"""Programs that end without closing anything."""

import pyomq as zmq
import pytest

PLAIN = "server.plain_server = 1; server.set_plain_auth(admit)"
CURVE = """
server.curve_publickey, server.curve_secretkey = zmq.curve_keypair()
server.curve_server = 1; server.set_curve_auth(admit)
client.curve_serverkey = server.curve_publickey
client.curve_publickey, client.curve_secretkey = zmq.curve_keypair()
"""


@pytest.mark.parametrize("policy", ["plain", "curve"])
def test_program_ends_while_a_callback_runs(run_script, policy):
    if not zmq.has(policy):
        pytest.skip(f"{policy} not compiled")
    out = run_script(f"""
import threading, time
import pyomq as zmq

def admit(peer):
    entered.set()
    for _ in range(100):
        time.sleep(0.001)  # Python ends while this wants the GIL back
    print("left", flush=True)
    return True

entered = threading.Event()
ctx = zmq.Context()
server, client = ctx.socket(zmq.PULL), ctx.socket(zmq.PUSH)
client.plain_username, client.plain_password = b"a", b"b"
{PLAIN if policy == "plain" else CURVE}
server.bind("tcp://127.0.0.1:0")
client.connect(server.last_endpoint)
entered.wait()
""")
    assert out == "left\n"


def test_program_ends_while_a_buffer_is_released(run_script):
    out = run_script("""
import threading, time
import pyomq as zmq

class Exporter:
    def __buffer__(self, flags):
        return memoryview(bytearray(100_000))

    def __release_buffer__(self, view):
        if threading.current_thread() is threading.main_thread():
            return
        entered.set()
        for _ in range(100):
            time.sleep(0.001)  # Python ends while this wants the GIL back
        print("left", flush=True)

entered = threading.Event()
ctx = zmq.Context()
pull, push = ctx.socket(zmq.PULL), ctx.socket(zmq.PUSH)
pull.bind("tcp://127.0.0.1:0")
push.connect(pull.last_endpoint)
push.send(Exporter(), copy=False)
assert entered.wait(10)
""")
    assert out == "left\n"
