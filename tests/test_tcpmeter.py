"""End-to-end tests: run tcpmeter as a subprocess in front of a local upstream."""
import asyncio
import gc
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "tcpmeter.py")
sys.path.insert(0, os.path.dirname(SCRIPT))
import tcpmeter  # noqa: E402


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def recv_all(sock):
    total = 0
    while True:
        data = sock.recv(65536)
        if not data:
            return total
        total += len(data)


class Upstream(threading.Thread):
    """Reads until the client half-closes, then replies with `reply` bytes."""

    def __init__(self, reply):
        super().__init__(daemon=True)
        self.reply = reply
        self.received = []
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen()
        self.port = self.sock.getsockname()[1]

    def run(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            with conn:
                self.received.append(recv_all(conn))
                conn.sendall(b"y" * self.reply)


class TcpmeterTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = os.path.join(self.tmp.name, "state.json")
        self.upstream = Upstream(reply=3_000_000)
        self.upstream.start()
        self.proc = None

    def tearDown(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        self.upstream.sock.close()
        self.tmp.cleanup()

    def start_meter(self, *extra, new_route=True):
        """Start tcpmeter on a fresh port (or the previous one, to reuse its route)."""
        if new_route:
            self.port = free_port()
            self.route = f"127.0.0.1:{self.port}=127.0.0.1:{self.upstream.port}"
        self.proc = subprocess.Popen(
            [sys.executable, SCRIPT, "-s", self.state, "-i", "0.2", *extra, self.route],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        line = self.proc.stdout.readline()
        self.assertIn("relaying", line)

    def stop_meter(self):
        self.proc.send_signal(signal.SIGTERM)
        out, _ = self.proc.communicate(timeout=5)
        self.assertEqual(self.proc.returncode, 0, out)
        with open(self.state) as f:
            return json.load(f)["routes"][self.route]

    def transfer(self, nbytes):
        with socket.create_connection(("127.0.0.1", self.port)) as c:
            c.sendall(b"x" * nbytes)
            c.shutdown(socket.SHUT_WR)  # half-close must reach the upstream
            return recv_all(c)

    def test_counts_exact_bytes(self):
        self.start_meter()
        for _ in range(2):
            self.assertEqual(self.transfer(5_000_000), 3_000_000)
        r = self.stop_meter()
        self.assertEqual(r["tx"], 10_000_000)
        self.assertEqual(r["rx"], 6_000_000)
        self.assertEqual(r["conns"], 2)

    def test_totals_persist_and_reset(self):
        self.start_meter()
        self.transfer(1000)
        self.stop_meter()

        self.start_meter(new_route=False)
        self.transfer(1000)
        r = self.stop_meter()
        self.assertEqual(r["tx"], 2000)
        self.assertEqual(r["rx"], 6_000_000)

        self.start_meter("--reset", new_route=False)
        self.transfer(1000)
        r = self.stop_meter()
        self.assertEqual(r["tx"], 1000)

    def test_upstream_unreachable(self):
        dead = free_port()
        self.port = free_port()
        self.route = f"127.0.0.1:{self.port}=127.0.0.1:{dead}"
        self.start_meter(new_route=False)
        with socket.create_connection(("127.0.0.1", self.port)) as c:
            self.assertEqual(recv_all(c), 0)  # closed, not hung
        self.proc.send_signal(signal.SIGTERM)
        out, _ = self.proc.communicate(timeout=5)
        self.assertIn("upstream connect failed", out)


class GarbageCollectionTest(unittest.TestCase):
    """In-process, so the test can force GC inside the relay's event loop."""

    def test_idle_half_closed_connection_survives_gc(self):
        # Client half-closes, then the upstream stays idle before replying. In that
        # state nothing outside the connection references its tasks, which used to
        # let the GC destroy them ("Task was destroyed but it is pending!").
        up = socket.socket()
        up.bind(("127.0.0.1", 0))
        up.listen()
        self.addCleanup(up.close)

        def upstream():
            conn, _ = up.accept()
            with conn:
                recv_all(conn)
                time.sleep(1)
                conn.sendall(b"y" * 1000)

        result = []

        def client(port):
            with socket.create_connection(("127.0.0.1", port), timeout=5) as c:
                c.sendall(b"x" * 1000)
                c.shutdown(socket.SHUT_WR)
                result.append(recv_all(c))

        async def main():
            meter = tcpmeter.Meter("")
            args = types.SimpleNamespace(connect_timeout=5, log_conns=False)
            handler = tcpmeter.make_handler("r", up.getsockname(), meter, args)
            srv = await asyncio.start_server(handler, "127.0.0.1", 0)
            threading.Thread(target=upstream, daemon=True).start()
            t = threading.Thread(target=client, args=(srv.sockets[0].getsockname()[1],))
            t.start()
            while t.is_alive():
                gc.collect()
                await asyncio.sleep(0.05)
            for _ in range(20):  # let the handler finish its bookkeeping
                if not meter.active:
                    break
                await asyncio.sleep(0.05)
            srv.close()
            return meter

        meter = asyncio.run(main())
        self.assertEqual(result, [1000])
        self.assertEqual(meter.total["r"], {"tx": 1000, "rx": 1000, "conns": 1})
        self.assertEqual(meter.active, 0)


if __name__ == "__main__":
    unittest.main()
