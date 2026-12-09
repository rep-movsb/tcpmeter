"""End-to-end tests: run tcpmeter as a subprocess in front of a local upstream."""
import asyncio
import concurrent.futures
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
from unittest import mock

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

    def test_hostname_upstream_many_concurrent(self):
        # "localhost" may resolve to ::1 first, where nothing listens: the relay
        # must fall back to 127.0.0.1.
        self.port = free_port()
        self.route = f"127.0.0.1:{self.port}=localhost:{self.upstream.port}"
        self.start_meter(new_route=False)
        with concurrent.futures.ThreadPoolExecutor(20) as pool:
            replies = list(pool.map(lambda _: self.transfer(100), range(20)))
        self.assertEqual(replies, [3_000_000] * 20)
        r = self.stop_meter()
        self.assertEqual((r["tx"], r["conns"]), (2000, 20))

    def test_upstream_unreachable(self):
        dead = free_port()
        self.port = free_port()
        self.route = f"127.0.0.1:{self.port}=127.0.0.1:{dead}"
        self.start_meter(new_route=False)
        with socket.create_connection(("127.0.0.1", self.port)) as c:
            self.assertEqual(recv_all(c), 0)  # closed, not hung
        self.proc.send_signal(signal.SIGTERM)
        out, _ = self.proc.communicate(timeout=5)
        # The client is named, so a failure can be traced to the app behind it.
        self.assertRegex(out, r"#1 127\.0\.0\.1:\d+ upstream connect failed after \d")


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
            args = types.SimpleNamespace(connect_timeout=5, log_conns=False, dns_ttl=60)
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


class ResolverTest(unittest.TestCase):
    """The upstream lookup is shared, so bursts don't queue on the thread pool."""

    def setUp(self):
        self.calls = 0
        self.fail = False
        real = socket.getaddrinfo

        def counting(*a, **k):
            self.calls += 1
            time.sleep(0.1)
            if self.fail:
                raise socket.gaierror(-2, "Name or service not known")
            return real(*a, **k)

        patcher = mock.patch("socket.getaddrinfo", counting)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_concurrent_callers_share_one_lookup(self):
        async def main():
            r = tcpmeter.Resolver("localhost", 80, ttl=60)
            results = await asyncio.gather(*(r.resolve() for _ in range(500)))
            await r.resolve()  # cached
            return results

        results = asyncio.run(main())
        self.assertEqual(self.calls, 1)
        self.assertIn(80, results[0][0][1])
        self.assertTrue(all(x == results[0] for x in results))

    def test_expires_after_ttl(self):
        async def main():
            r = tcpmeter.Resolver("localhost", 80, ttl=0.2)
            await r.resolve()
            await asyncio.sleep(0.3)
            await r.resolve()

        asyncio.run(main())
        self.assertEqual(self.calls, 2)

    def test_timed_out_caller_does_not_cancel_shared_lookup(self):
        async def main():
            r = tcpmeter.Resolver("localhost", 80, ttl=60)
            patient = asyncio.ensure_future(r.resolve())
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(r.resolve(), 0.01)
            return await patient

        self.assertTrue(asyncio.run(main()))
        self.assertEqual(self.calls, 1)

    def test_failed_refresh_keeps_previous_addresses(self):
        async def main():
            r = tcpmeter.Resolver("localhost", 80, ttl=0)
            first = await r.resolve()
            self.fail = True
            with mock.patch.object(tcpmeter, "log"):
                again = await r.resolve()
            self.assertEqual(again, first)
            fresh = tcpmeter.Resolver("localhost", 80, ttl=0)
            with self.assertRaises(OSError):
                await fresh.resolve()

        asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
