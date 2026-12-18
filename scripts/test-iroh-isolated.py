#!/usr/bin/env python3
"""Run the ignored Iroh fixture in isolated Linux network namespaces.

Requires a Docker image with iproute2/iptables and the test binary's runtime
libraries. The binary is read from a named Cargo target volume. No host ports
are published; only the dedicated test containers receive NET_ADMIN.
"""
import argparse
import ipaddress
import json
import queue
import subprocess
import threading
import time
import uuid


class Peer:
    def __init__(self, command):
        self.lines = queue.Queue()
        self.output = []
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, bufsize=1)
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        for line in self.process.stdout:
            self.output.append(line)
            self.lines.put(line)
        self.lines.put(None)

    def expect(self, marker, timeout=45):
        deadline = time.monotonic() + timeout
        while True:
            try:
                line = self.lines.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty as error:
                raise AssertionError(f"Timed out waiting for {marker}\n{''.join(self.output)}") from error
            if line is None:
                raise AssertionError(f"Peer exited before {marker}\n{''.join(self.output)}")
            if f"IROH_TEST {marker}" in line:
                return

    def resume(self):
        self.process.stdin.write("continue\n")
        self.process.stdin.flush()

    def finish(self):
        code = self.process.wait(timeout=20)
        assert code == 0, ''.join(self.output)


class Fixture:
    def __init__(self, args):
        self.args = args
        self.docker = ["docker", "--context", args.context]
        self.name = "omq-iroh-test-" + uuid.uuid4().hex[:10]
        self.containers = []
        self.peers = []

    def run(self, *args):
        return subprocess.check_output(self.docker + list(args), text=True).strip()

    def start(self):
        self.run("network", "create", self.name)
        network = json.loads(self.run("network", "inspect", self.name))[0]
        subnet = network["IPAM"]["Config"][0]["Subnet"]
        self.subnet = ipaddress.ip_network(subnet)
        self.gateway = network["IPAM"]["Config"][0]["Gateway"]
        self.addresses = {}
        for role in ["server", "client", "relay"]:
            name = self.name + "-" + role
            self.run("run", "-d", "--name", name, "--network", self.name,
                     "--cap-add", "NET_ADMIN", "--cpus", "0.5", "--memory", "512m",
                     "--mount", f"type=volume,src={self.args.volume},dst=/target,readonly",
                     self.args.image, "sleep", "infinity")
            self.containers.append(name)
            info = json.loads(self.run("inspect", name))[0]
            self.addresses[role] = info["NetworkSettings"]["Networks"][self.name]["IPAddress"]

    def peer(self, role, mode):
        args = ["exec", "-i", "-e", f"OMQ_IROH_ROLE={role}",
                "-e", f"OMQ_IROH_MODE={mode}",
                "-e", f"OMQ_IROH_SERVER_ADDR={self.addresses['server']}:33445",
                "-e", f"OMQ_IROH_RELAY=http://{self.addresses['relay']}:33446",
                self.name + "-" + role, self.args.binary,
                "transport::iroh::tests::isolated::isolated_network_peer",
                "--exact", "--ignored", "--nocapture"]
        peer = Peer(self.docker + args)
        self.peers.append(peer)
        return peer

    def network(self, role, *args):
        return self.run("exec", self.name + "-" + role, *args)

    def close(self):
        for container in self.containers:
            subprocess.run(self.docker + ["rm", "-f", container], check=False,
                           stdout=subprocess.DEVNULL)
        for peer in self.peers:
            try:
                peer.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                peer.process.kill()
        subprocess.run(self.docker + ["network", "rm", self.name], check=False,
                       stdout=subprocess.DEVNULL)


def scenario(args, name, mode):
    fixture = Fixture(args)
    try:
        fixture.start()
        relay = None
        if mode in ["relay", "migration"]:
            relay = fixture.peer("relay", mode)
            relay.expect("BOUND")
        server = fixture.peer("server", mode)
        server.expect("BOUND")
        client = fixture.peer("client", mode)
        client.expect("READY")
        if name == "relay_restart":
            relay.resume()
            relay.finish()
            relay = fixture.peer("relay", mode)
            relay.expect("BOUND")
        if name == "packet_loss":
            fixture.network("client", "iptables", "-I", "INPUT", "-p", "udp", "-j", "DROP")
        if name == "address_change":
            old = fixture.addresses["client"]
            new = str(fixture.subnet.network_address + 200)
            prefix = fixture.subnet.prefixlen
            fixture.network("client", "ip", "addr", "del", f"{old}/{prefix}", "dev", "eth0")
            fixture.network("client", "ip", "addr", "add", f"{new}/{prefix}", "dev", "eth0")
            fixture.network("client", "ip", "route", "replace", "default", "via", fixture.gateway)
        client.resume()
        client.expect("RESUMING")
        if name == "packet_loss":
            # Deliberate fault duration, not a readiness or synchronization sleep.
            time.sleep(2)
            counters = fixture.network("client", "iptables", "-L", "INPUT", "-v", "-n", "-x")
            dropped = [int(line.split()[0]) for line in counters.splitlines()
                       if "DROP" in line and "udp" in line]
            assert dropped and sum(dropped) > 0, "fault must actually discard packets"
            fixture.network("client", "iptables", "-D", "INPUT", "-p", "udp", "-j", "DROP")
        client.expect("PASS")
        server.expect("PASS")
        client.resume()
        client.finish()
        server.finish()
        if relay:
            relay.resume()
            relay.finish()
        print(f"PASS {name}", flush=True)
    except Exception:
        for index, peer in enumerate(fixture.peers):
            print(f"PEER {index}\n{''.join(peer.output)}", flush=True)
        raise
    finally:
        fixture.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="colima")
    parser.add_argument("--image", default="omq-iroh-network-tests")
    parser.add_argument("--volume", default="omq-iroh-overnight-target")
    parser.add_argument("--binary", required=True)
    parser.add_argument("--scenario")
    args = parser.parse_args()
    cases = [("direct", "direct"), ("relay_only", "relay"), ("mdns", "mdns"),
             ("relay_restart", "relay"), ("packet_loss", "direct"),
             ("address_change", "migration")]
    if args.scenario:
        cases = [case for case in cases if case[0] == args.scenario]
        assert cases, "unknown scenario"
    for name, mode in cases:
        scenario(args, name, mode)


if __name__ == "__main__":
    main()
