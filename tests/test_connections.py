"""The connections that a client keeps open, and what it does when one fails."""
import base64
import http.client
import os
import pickle
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, List, Optional, Tuple
from unittest import mock

from fake_heaven import DROP, HeavenTest, quiet, refusal, sandbox

import heaven.client
from heaven import HeavenError


def echo(r):
    return 200, {"path": r.path, **r.query}


class ConnectionTest(HeavenTest):
    def test_calls_share_one_connection_until_the_client_closes_it(self):
        server = self.serve(answer=echo)
        client = server.client()
        for i in range(50):
            self.assertEqual(client.request("GET", "/v2/echo", query={"n": i}), {"path": "/v2/echo", "n": str(i)})
        self.assertEqual(len(server.peers), 1)
        self.assertNotIn("connection", server.seen[0].headers)
        client.close()
        self.assertEqual(client.request("GET", "/v2/echo"), {"path": "/v2/echo"})
        self.assertEqual(len(server.peers), 2)

    def test_a_connection_that_the_server_closed_is_replaced_at_once_without_doing_anything_twice(self):
        # Each answer closes its connection without saying so, so the next
        # request goes on a connection that is already gone.
        server = self.serve(answer=echo, close_idle=True)
        client = server.client(max_retries=0)
        for i in range(3):
            self.assertEqual(client.request("POST", "/v2/echo", body={"n": i}, idempotency_key=f"k{i}"), {"path": "/v2/echo"})
        self.assertEqual([(r.conn, r.key) for r in server.seen], [(0, "k0"), (1, "k1"), (2, "k2")])
        self.assertEqual(self.clock.now, 1000)

    def test_a_lost_answer_after_a_change_sends_the_same_change_again(self):
        made = {}

        def answer(r):
            if r.method == "GET":
                return echo(r)
            first = r.key not in made
            made.setdefault(r.key, r.json)
            return DROP if first else (200, {"made": len(made)})

        server = self.serve(answer=answer)
        client = server.client()
        # The first goes on a new connection, the second on a kept one.
        self.assertEqual(client.request("POST", "/v2/sandboxes", body={"name": "a"}), {"made": 1})
        client.request("GET", "/v2/echo")
        self.assertEqual(client.request("POST", "/v2/sandboxes", body={"name": "b"}), {"made": 2})
        posts = [r for r in server.seen if r.method == "POST"]
        self.assertEqual([r.json for r in posts], [{"name": "a"}] * 2 + [{"name": "b"}] * 2)
        self.assertEqual((posts[0].key, posts[2].key), (posts[1].key, posts[3].key))
        self.assertNotEqual(posts[0].key, posts[2].key)
        # A new connection that fails is sent again after a pause, a kept one at once.
        self.assertGreaterEqual(posts[1].at - posts[0].at, 0.25)
        self.assertEqual(posts[3].at, posts[2].at)

    def test_a_change_that_a_kept_connection_lost_may_have_been_made_when_its_repeat_is_refused(self):
        # The other end can have closed it before the change arrived or after
        # it was made. From here both look the same.
        stopped = refusal(409, "wrong_state", state="stopped")
        calls = {"exec": lambda box: box.exec("make"), "mkdir": lambda box: box.fs.mkdir("a"), "write": lambda box: box.fs.write("a", "x")}
        for name, call in calls.items():
            for retries in (0, 3):
                for replies, unknown in ([DROP, stopped], True), ([stopped], False):
                    with self.subTest(name, retries=retries, unknown=unknown):
                        server = self.serve(sandbox("running"), *replies)
                        with self.assertRaises(HeavenError) as raised:
                            call(server.client(max_retries=retries).sandboxes.get("s"))
                        error = raised.exception
                        self.assertEqual((error.code, error.outcome_unknown), ("wrong_state", unknown))
                        self.assertEqual("may have been made" in error.message, unknown)
                        self.assertEqual(error.job, error.idempotency_key if name == "exec" and unknown else None)
                        self.assertEqual([(r.conn, r.key) for r in server.seen[1:]], [(i, error.idempotency_key) for i in range(len(replies))])
        # An answer settles it, also for the next change.
        server = self.serve(sandbox("running"), DROP, (200, {"sandbox": "s"}), stopped)
        fs = server.client(max_retries=0).sandboxes.get("s").fs
        fs.mkdir("a")
        with self.assertRaises(HeavenError) as raised:
            fs.mkdir("b")
        self.assertFalse(raised.exception.outcome_unknown)
        # A read changes nothing.
        for read in (lambda box: box.fs.stat("a"), lambda box: box.read_file("a"), lambda box: box.result("j")):
            server = self.serve(sandbox("running"), DROP, stopped)
            with self.assertRaises(HeavenError) as raised:
                read(server.client(max_retries=0).sandboxes.get("s"))
            self.assertEqual((raised.exception.outcome_unknown, raised.exception.idempotency_key, len(server.seen)), (False, None, 3))
        self.assertEqual(self.clock.now, 1000)

    def test_a_timeout_on_a_kept_connection_is_sent_again_only_after_a_pause(self):
        slow = threading.Event()

        def answer(r):
            if r.query.get("slow") and not slow.is_set():
                slow.set()
                time.sleep(0.5)
            return echo(r)

        server = self.serve(answer=answer)
        client = server.client(timeout=0.2)
        client.request("GET", "/v2/echo")
        self.assertEqual(client.request("GET", "/v2/echo", query={"slow": 1})["slow"], "1")
        slow_ones = [r for r in server.seen if r.query.get("slow")]
        self.assertEqual(len(slow_ones), 2)
        self.assertGreaterEqual(self.clock.now - 1000, 0.25)

    def test_a_connection_idle_for_90_seconds_is_not_used_again(self):
        server = self.serve(answer=echo)
        client = server.client()
        client.request("GET", "/v2/echo")
        self.clock.now += 89
        client.request("GET", "/v2/echo")
        self.clock.now += 91
        client.request("GET", "/v2/echo")
        self.assertEqual([r.conn for r in server.seen], [0, 0, 1])

    def test_threads_share_the_connections_and_never_get_each_others_answers(self):
        server = self.serve(answer=echo)
        client = server.client()
        start = threading.Barrier(16, timeout=5)
        wrong: List[Any] = []

        def caller(n):
            start.wait()
            for i in range(25):
                got = client.request("GET", f"/v2/t{n}", query={"i": i})
                if got != {"path": f"/v2/t{n}", "i": str(i)}:
                    wrong.append(got)

        threads = [threading.Thread(target=caller, args=(n,)) for n in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual((wrong, len(server.seen)), ([], 16 * 25))
        self.assertLessEqual(len(server.peers), 16)

    def test_at_most_16_idle_connections_are_kept(self):
        gate = threading.Barrier(20, timeout=5)

        def answer(r):
            gate.wait()
            return echo(r)

        server = self.serve(answer=answer)
        client = server.client()
        threads = [threading.Thread(target=client.request, args=("GET", "/v2/echo")) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(server.peers), 20)
        self.assertEqual(len(client._connections._idle), 16)
        client.close()
        self.assertEqual(client._connections._idle, [])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_child_opens_its_own_connections(self):
        server = self.serve(answer=echo)
        client = server.client()
        client.request("GET", "/v2/parent")
        read, write = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # a process with threads
            pid = os.fork()
        if pid == 0:
            ok = False
            try:
                ok = all(client.request("GET", "/v2/child", query={"i": i}) == {"path": "/v2/child", "i": str(i)}
                         for i in range(20))
            finally:
                os.write(write, b"1" if ok else b"0")
                os._exit(0)
        os.close(write)
        parent = [client.request("GET", "/v2/parent", query={"i": i}) for i in range(20)]
        child = os.read(read, 1)
        os.close(read)
        os.waitpid(pid, 0)
        self.assertEqual(child, b"1")
        self.assertEqual(parent, [{"path": "/v2/parent", "i": str(i)} for i in range(20)])
        conns = {path: {r.conn for r in server.seen if r.path == path} for path in ("/v2/parent", "/v2/child")}
        self.assertEqual(conns["/v2/parent"], {0})
        self.assertEqual(len(conns["/v2/child"]), 1)
        self.assertNotIn(0, conns["/v2/child"])
        # The child's end left the parent's connection open.
        client.request("GET", "/v2/parent")
        self.assertEqual(server.seen[-1].conn, 0)

    def test_a_client_can_be_pickled_with_its_connections_open(self):
        server = self.serve(answer=echo)
        client = server.client()
        client.request("GET", "/v2/echo")
        copy = pickle.loads(pickle.dumps(client))
        self.assertEqual(copy.request("GET", "/v2/copy"), {"path": "/v2/copy"})
        client.request("GET", "/v2/echo")
        self.assertEqual([r.conn for r in server.seen], [0, 1, 0])


class ProxyTest(HeavenTest):
    def proxy(self, port: int) -> "Proxy":
        proxy = Proxy(port)
        self.addCleanup(proxy.close)
        return proxy

    def client(self, server, env, **options):
        # Proxies are read once, when the client is made.
        with mock.patch.dict(os.environ, {"http_proxy": "", "https_proxy": "", "no_proxy": "", **env}):
            return server.client(**options) if not options.get("base_url") else heaven.Heaven("project-key", **options)

    def test_a_proxy_from_the_environment_carries_the_requests_and_its_sign_in(self):
        server = self.serve(answer=echo)
        proxy = self.proxy(server.port)
        client = self.client(server, {"http_proxy": f"http://user:p%40ss@127.0.0.1:{proxy.port}"})
        for i in range(3):
            self.assertEqual(client.request("POST", "/v2/echo", query={"i": i}, body={}), {"path": "/v2/echo", "i": str(i)})
        sign_in = "Basic " + base64.b64encode(b"user:p@ss").decode()
        self.assertEqual(proxy.seen, [("POST", f"http://127.0.0.1:{server.port}/v2/echo?i={i}", sign_in) for i in range(3)])
        self.assertEqual(len(proxy.peers), 1)
        self.assertNotIn("proxy-authorization", server.seen[0].headers)

        bypass = self.client(server, {"http_proxy": f"http://127.0.0.1:{proxy.port}", "no_proxy": "127.0.0.1"})
        bypass.request("GET", "/v2/echo")
        self.assertEqual(len(proxy.seen), 3)

    @unittest.skipUnless(shutil.which("openssl"), "needs openssl to make a certificate")
    def test_https_goes_through_one_tunnel_that_is_kept(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder)
        ca, cert, key = certificate(folder, "heaven.test")
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(cert, key)
        tls.set_alpn_protocols(["http/1.1"])
        server = self.serve(answer=echo, tls=tls)
        proxy = self.proxy(server.port)
        trusted = ssl.create_default_context
        with mock.patch.object(heaven.client.ssl, "create_default_context", lambda: trusted(cafile=ca)):
            client = self.client(server, {"https_proxy": f"127.0.0.1:{proxy.port}"}, base_url="https://heaven.test")
            for i in range(3):
                self.assertEqual(client.request("GET", "/v2/echo", query={"i": i}), {"path": "/v2/echo", "i": str(i)})
        self.assertEqual(proxy.seen, [("CONNECT", "heaven.test:443", None)])
        self.assertEqual({(r.conn, r.alpn, r.headers["host"]) for r in server.seen}, {(0, "http/1.1", "heaven.test")})

        with mock.patch.object(heaven.client.ssl, "create_default_context", lambda: trusted(cafile=ca)):
            signed = self.client(server, {"https_proxy": f"http://u:p@127.0.0.1:{proxy.port}"}, base_url="https://heaven.test")
            signed.request("GET", "/v2/echo")
        self.assertEqual(proxy.seen[-1], ("CONNECT", "heaven.test:443", "Basic " + base64.b64encode(b"u:p").decode()))
        # Through the tunnel, the certificate is still checked.
        with self.assertRaises(HeavenError):
            self.client(server, {"https_proxy": f"127.0.0.1:{proxy.port}"}, base_url="https://heaven.test",
                        max_retries=0).request("GET", "/v2/echo")


class Proxy:
    """A proxy on loopback that sends everything on to ``port`` and records
    each request: its method, target and sign-in."""

    def __init__(self, port: int) -> None:
        self.seen: List[Tuple[str, str, Optional[str]]] = []
        self.peers: List[Any] = []
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                super().setup()
                proxy.peers.append(self.client_address)

            def log_message(self, *args: Any) -> None:
                pass

            def do_CONNECT(self) -> None:
                proxy.seen.append((self.command, self.path, self.headers.get("Proxy-Authorization")))
                upstream = socket.create_connection(("127.0.0.1", port))
                self.send_response(200, "Connection established")
                self.end_headers()
                self.close_connection = True
                relay(self.connection, upstream)

            def forward(self) -> None:
                proxy.seen.append((self.command, self.path, self.headers.get("Proxy-Authorization")))
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                url = urllib.parse.urlsplit(self.path)
                conn = http.client.HTTPConnection("127.0.0.1", port)
                headers = {k: v for k, v in self.headers.items() if k.lower() != "proxy-authorization"}
                conn.request(self.command, url.path + ("?" + url.query if url.query else ""), body=body, headers=headers)
                answer = conn.getresponse()
                data = answer.read()
                conn.close()
                self.send_response(answer.status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = do_PATCH = do_DELETE = forward

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.handle_error = quiet(self._server)  # type: ignore[method-assign]
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def relay(a: socket.socket, b: socket.socket) -> None:
    def copy(source: socket.socket, target: socket.socket) -> None:
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                target.sendall(data)
        except OSError:
            pass
        finally:
            try:
                target.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    back = threading.Thread(target=copy, args=(b, a), daemon=True)
    back.start()
    copy(a, b)
    back.join()
    b.close()


def certificate(folder: str, name: str) -> Tuple[str, str, str]:
    """A test authority, and a certificate and key for ``name`` from it."""
    def run(*args: str) -> None:
        subprocess.run(["openssl", *args], cwd=folder, check=True, capture_output=True)

    ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    run("req", "-x509", *ec, "-days", "2", "-subj", "/CN=Heaven SDK test", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.pem")
    run("req", *ec, "-subj", "/CN=" + name, "-keyout", "key.pem", "-out", "req.pem")
    with open(os.path.join(folder, "ext"), "w") as f:
        f.write(f"subjectAltName=DNS:{name}\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                "extendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n")
    run("x509", "-req", "-in", "req.pem", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "2",
        "-extfile", "ext", "-out", "cert.pem")
    return tuple(os.path.join(folder, f) for f in ("ca.pem", "cert.pem", "key.pem"))  # type: ignore[return-value]


if __name__ == "__main__":
    unittest.main()
