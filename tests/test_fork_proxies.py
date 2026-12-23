"""Proxies and connections across fork(). A forked child must not ask macOS
for its proxy settings once its parent has: it crashes. It must not go
without a proxy that the settings ask for either."""
import json
import os
import pathlib
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
from typing import Any, Callable, List
from unittest import mock

from fake_heaven import HeavenTest
from test_connections import Proxy, certificate, echo

import heaven
import heaven.client

needs_fork = unittest.skipUnless(hasattr(os, "fork"), "needs fork")


def in_child(work: Callable[[], Any]) -> List[Any]:
    """``["ok", result]`` or ``["error", text]`` of ``work`` in a forked child.
    A child that crashes fails the test."""
    read, write = os.pipe()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)  # a process with threads
        pid = os.fork()
    if pid == 0:
        try:
            answer = ["ok", work()]
        except BaseException as error:  # noqa: B036 - everything goes back to the parent
            answer = ["error", f"{type(error).__name__}: {error}"]
        os.write(write, json.dumps(answer).encode())
        os._exit(0)
    os.close(write)
    data = b""
    while True:
        chunk = os.read(read, 65536)
        if not chunk:
            break
        data += chunk
    os.close(read)
    _, status = os.waitpid(pid, 0)
    if not os.WIFEXITED(status):
        raise AssertionError(f"the child was killed by signal {os.WTERMSIG(status)}")
    return json.loads(data)


def no_proxy_variables() -> Any:
    return mock.patch.dict(os.environ, {k: "" for k in os.environ if k.lower().endswith("_proxy")})


@needs_fork
class ForkProxyTest(HeavenTest):
    """macOS's settings come from stand-ins here, so this runs everywhere."""

    def setUp(self) -> None:
        super().setUp()
        self.server = self.serve(answer=echo)
        self.proxy = Proxy(self.server.port)
        self.addCleanup(self.proxy.close)
        self.parent = os.getpid()
        self.settings = ({"http": f"http://user:pw@127.0.0.1:{self.proxy.port}"},
                         {"exclude_simple": False, "exceptions": ["*.local", "169.254/16", "skip.example"]})
        self.asked: List[int] = []
        for name, value in (("_MACOS", True), ("_FORKED", False), ("_SETTINGS", None), ("_ask_here", self.ask_here),
                            ("_ASK", "print(" + repr(json.dumps(self.settings)) + ")")):
            patch = mock.patch.object(heaven.client, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        variables = no_proxy_variables()
        variables.start()
        self.addCleanup(variables.stop)

    def ask_here(self) -> Any:
        if os.getpid() != self.parent:
            raise AssertionError("a forked child asked macOS itself")
        self.asked.append(1)
        return self.settings

    def client(self, base_url: str = "") -> Any:
        return heaven.Heaven("project-key", base_url=base_url or f"http://127.0.0.1:{self.server.port}")

    def proxied(self, *paths: str) -> List[bool]:
        """Whether each request reached Heaven once, through the proxy and
        with its sign-in. The proxy runs in this process, so a child's
        requests are counted here after it ends."""
        url = f"http://127.0.0.1:{self.server.port}"
        return [self.proxy.seen.count(("GET", url + path, "Basic dXNlcjpwdw==")) == 1 and
                [r.path for r in self.server.seen].count(path) == 1 for path in paths]

    def test_a_client_uses_macos_proxies_and_their_exceptions(self):
        self.assertEqual(self.client().request("GET", "/v2/parent"), {"path": "/v2/parent"})
        self.assertEqual(self.proxied("/v2/parent"), [True])
        self.assertEqual(heaven.client._proxy("http://skip.example"), None)
        self.assertEqual(len(self.asked), 2)
        # Proxy variables win, and NO_PROXY alone means none: macOS is not asked.
        with mock.patch.dict(os.environ, {"no_proxy": "*"}):
            self.assertEqual(heaven.client._proxy("http://heaven.test"), None)
        with mock.patch.dict(os.environ, {"https_proxy": "http://10.0.0.1:8080"}):
            self.assertEqual(heaven.client._proxy("https://heaven.test"), ("10.0.0.1", 8080, {}))
        self.assertEqual(len(self.asked), 2)

    def test_a_child_uses_the_proxy_its_parent_learned_and_never_asks_macos(self):
        inherited = self.client()
        with mock.patch.object(heaven.client, "_ASK", "raise SystemExit(3)"):
            got = in_child(lambda: [inherited.request("GET", "/v2/inherited"), self.client().request("GET", "/v2/made-in-child")])
        self.assertEqual(got, ["ok", [{"path": "/v2/inherited"}, {"path": "/v2/made-in-child"}]])
        self.assertEqual(len(self.asked), 1)
        inherited.request("GET", "/v2/parent")
        self.assertEqual(self.proxied("/v2/inherited", "/v2/made-in-child", "/v2/parent"), [True] * 3)

    def test_a_child_whose_parent_never_asked_asks_a_new_process(self):
        got = in_child(lambda: self.client().request("GET", "/v2/made-in-child"))
        self.assertEqual((got, self.asked), (["ok", {"path": "/v2/made-in-child"}], []))
        self.assertEqual(self.proxied("/v2/made-in-child"), [True])

    def test_a_child_that_cannot_learn_the_settings_refuses_instead_of_going_without(self):
        with mock.patch.object(heaven.client, "_ASK", "raise SystemExit(1)"):
            got = in_child(self.client)
        self.assertEqual(got[0], "error")
        self.assertIn("Set HTTPS_PROXY, or NO_PROXY=* for none", got[1])
        self.assertEqual(len(self.proxy.seen), 0)

    def test_a_child_runs_only_a_python_to_learn_the_settings(self):
        def child():
            with mock.patch.object(sys, "executable", "/usr/bin/false"), mock.patch("subprocess.run") as run:
                try:
                    self.client()
                except ValueError as error:
                    return [str(error), run.call_count]
            return None

        got = in_child(child)
        self.assertEqual(got[0], "ok")
        self.assertIn("Set HTTPS_PROXY", got[1][0])
        self.assertEqual(got[1][1], 0)

    def test_proxy_variables_in_a_child_are_used_without_asking_macos(self):
        def child():
            with mock.patch.object(heaven.client, "_ASK", "raise SystemExit(3)"):
                os.environ["http_proxy"] = f"http://user:pw@127.0.0.1:{self.proxy.port}"
                through = self.client().request("GET", "/v2/variable")
                os.environ["no_proxy"] = "127.0.0.1"
                direct = self.client().request("GET", "/v2/direct")
                return [through, direct, heaven.client._SETTINGS]

        self.assertEqual(in_child(child), ["ok", [{"path": "/v2/variable"}, {"path": "/v2/direct"}, None]])
        self.assertEqual(self.proxied("/v2/variable"), [True])
        self.assertEqual([seen for seen in self.proxy.seen if seen[1].endswith("/v2/direct")], [])

    def test_a_fork_while_other_threads_use_the_client(self):
        client = self.client()
        stop = threading.Event()
        wrong: List[Any] = []

        def caller(n: int) -> None:
            while not stop.is_set():
                if client.request("GET", f"/v2/thread{n}") != {"path": f"/v2/thread{n}"}:
                    wrong.append(n)

        threads = [threading.Thread(target=caller, args=(n,)) for n in range(4)]
        for t in threads:
            t.start()
        try:
            for i in range(3):
                got = in_child(lambda: [client.request("GET", f"/v2/child{i}"), self.client().request("GET", f"/v2/new{i}"),
                                        len(client._connections._idle)])
                # The child took none of the parent's connections.
                self.assertEqual(got, ["ok", [{"path": f"/v2/child{i}"}, {"path": f"/v2/new{i}"}, 1]])
                self.assertEqual(self.proxied(f"/v2/child{i}", f"/v2/new{i}"), [True, True])
        finally:
            stop.set()
            for t in threads:
                t.join()
        self.assertEqual(wrong, [])
        self.assertEqual(len(self.asked), 1)


@needs_fork
@unittest.skipUnless(shutil.which("openssl"), "needs openssl to make a certificate")
class ForkCleanupTest(HeavenTest):
    def test_parent_and_child_each_close_only_their_own_connections(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder)
        ca, cert, key = certificate(folder, "localhost")
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(cert, key)
        server = self.serve(answer=echo, tls=tls)
        trusted = ssl.create_default_context
        patch = mock.patch.object(heaven.client.ssl, "create_default_context", lambda: trusted(cafile=ca))
        patch.start()
        self.addCleanup(patch.stop)
        with no_proxy_variables(), mock.patch.object(heaven.client, "_MACOS", False):
            client = heaven.Heaven("project-key", base_url=f"https://localhost:{server.port}")
        client.request("GET", "/v2/parent")

        def child_closes():
            client.request("GET", "/v2/child")
            client.close()

        # The child neither uses nor closes the parent's TLS connection.
        self.assertEqual(in_child(child_closes), ["ok", None])
        self.assertEqual([r.conn for r in server.seen if r.path == "/v2/child"], [1])
        client.request("GET", "/v2/parent")
        self.assertEqual([r.conn for r in server.seen if r.path == "/v2/parent"], [0, 0])

        # The parent's close leaves the child's own connection open.
        ready, go = os.pipe(), os.pipe()

        def child_keeps():
            client.request("GET", "/v2/kept")
            os.write(ready[1], b"1")
            os.read(go[0], 1)
            client.request("GET", "/v2/kept")

        result: List[Any] = []
        waiting = threading.Thread(target=lambda: result.append(in_child(child_keeps)))
        waiting.start()
        os.read(ready[0], 1)
        client.close()
        os.write(go[1], b"1")
        waiting.join()
        for fd in ready + go:
            os.close(fd)
        # The second request came on the child's first connection: the server
        # saw it on one connection only, which is not the parent's.
        kept = [r.conn for r in server.seen if r.path == "/v2/kept"]
        self.assertEqual((result[0][0], len(set(kept)), 0 in kept), ("ok", 1, False))
        client.request("GET", "/v2/parent")
        self.assertNotEqual(server.seen[-1].conn, 0)


SCRIPT = """
import json, os, sys, urllib.request
import heaven, heaven.client
for name in list(os.environ):
    if name.lower().endswith("_proxy"):
        del os.environ[name]
first = sys.argv[1]
if first == "client":
    parent = heaven.Heaven("k", base_url="https://heaven.test")._connections._proxy
else:
    urllib.request.getproxies()  # as a program that used urllib before
    parent = heaven.client._proxy("https://heaven.test")
read, write = os.pipe()
pid = os.fork()
if pid == 0:
    child = heaven.Heaven("k", base_url="https://heaven.test")._connections._proxy
    os.write(write, json.dumps([child, heaven.client._FORKED]).encode())
    os._exit(0)
os.close(write)
answer = os.read(read, 65536)
_, status = os.waitpid(pid, 0)
print(json.dumps({"status": status, "child": json.loads(answer or b"null"), "parent": parent}))
"""


@needs_fork
@unittest.skipUnless(sys.platform == "darwin", "macOS's own proxy settings")
class MacOSForkTest(unittest.TestCase):
    """The real settings of this Mac, in a separate process each."""

    def run_script(self, first: str) -> Any:
        env = {k: v for k, v in os.environ.items() if not k.lower().endswith("_proxy")}
        env["PYTHONPATH"] = str(pathlib.Path(heaven.__file__).resolve().parents[1])
        out = subprocess.run([sys.executable, "-W", "ignore", "-c", SCRIPT, first], env=env, capture_output=True,
                             text=True, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def test_a_child_makes_a_client_after_its_parent_asked_macos(self):
        # Asking again in this child would crash it with SIGSEGV.
        for first in ("client", "urllib"):
            with self.subTest(first):
                got = self.run_script(first)
                self.assertEqual(got["status"], 0, "the child crashed")
                self.assertEqual(got["child"], [got["parent"], True])


if __name__ == "__main__":
    unittest.main()
