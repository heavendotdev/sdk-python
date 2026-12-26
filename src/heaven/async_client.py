"""The HTTP client for Heaven sandboxes in an event loop."""
from __future__ import annotations

import asyncio
import ssl
from typing import TYPE_CHECKING, Any, Mapping, Optional
from weakref import WeakKeyDictionary

from .async_sandboxes import AsyncSandboxes
from .client import _IDLE, NATIVE, _Call, _Client, _proxy, request

if TYPE_CHECKING:
    import httpx

# The most idle connections that a client keeps. Each sandbox or command that
# is waited for has one under way.
_KEEP = 100


class AsyncHeaven(_Client):
    """A client for Linux sandboxes in an asyncio event loop. Use
    ``sandboxes``. It needs ``pip install "heaven-sdk[async]"``::

        async with AsyncHeaven() as client:
            async with await client.sandboxes.create() as box:
                job = await box.exec("uname -s")

    It takes the options of :class:`Heaven` and follows the same rules. No
    request takes a thread, so one loop can wait for as many sandboxes and
    commands as you like. ``async with`` or ``close()`` closes the
    connections. Later requests open new ones, also in another event loop.

    Cancelling a task ends its wait. A command that Heaven has accepted goes
    on: end it with ``cancel`` on its job. What nobody would know of is ended
    too, which can take a few seconds: the sandbox that ``create`` or ``fork``
    was making, and the command of an ``exec`` that was still being sent.
    With an ``idempotency_key`` of yours that command goes on, and the key is
    its job ID. If it is not certain that nothing is left, you get a
    :class:`HeavenError` with the code ``cleanup_failed`` that says what can
    be, in place of the ``CancelledError``.
    """

    def __init__(self, api_key: Optional[str] = None, *, domain: Optional[str] = None, base_url: Optional[str] = None,
                 timeout: Optional[float] = None, max_retries: int = 5) -> None:
        try:
            import httpx
        except ImportError as error:
            raise ImportError('AsyncHeaven needs httpx. Install it with: pip install "heaven-sdk[async]"') from error
        super().__init__(api_key, domain, base_url, timeout, max_retries)
        self._httpx = httpx
        self._proxy = _proxy(self.base_url)
        self._tls: Optional[ssl.SSLContext] = None
        # A connection belongs to the event loop that opened it.
        self._open: WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient] = WeakKeyDictionary()
        self.sandboxes = AsyncSandboxes(self)

    async def close(self) -> None:
        """Close the connections that the client keeps open in this event
        loop. It can still be used, and then opens new ones."""
        http = self._open.pop(asyncio.get_running_loop(), None)
        if http is not None:
            await http.aclose()

    async def __aenter__(self) -> AsyncHeaven:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def request(self, method: str, path: str, *, query: Optional[Mapping[str, Any]] = None,
                      body: Optional[Mapping[str, Any]] = None, content: Optional[bytes] = None,
                      idempotency_key: Optional[str] = None) -> Any:
        """Send one request and return its decoded answer, or raise a
        :class:`HeavenError`. Every other method is built on it.

        ``path`` is an address of the API such as ``/v2/sandboxes``. ``body``
        is sent as JSON, and ``content`` as raw bytes.
        """
        return await request(NATIVE, self, method, path, query=query, body=body, content=content,
                             idempotency_key=idempotency_key)

    async def _exchange(self, call: _Call) -> Any:
        budget = call.budget()
        try:
            async with self._http().stream(call.method, self.base_url + call.target, content=call.data,
                                           headers=call.headers, timeout=budget) as answer:
                body = b"".join([part async for part in answer.aiter_raw()])
        except (self._httpx.RequestError, OSError) as e:  # refused, reset, timed out, closed early
            raise call.lost(isinstance(e, (self._httpx.TimeoutException, TimeoutError)), e) from e
        return call.read(answer.status_code, answer.headers.get("Content-Encoding"), body)

    def _http(self) -> httpx.AsyncClient:
        """The connections of this event loop."""
        loop = asyncio.get_running_loop()
        http = self._open.get(loop)
        if http is None:
            # A client keeps its loop alive, so a loop that ended without a
            # close would stay here, with its connections.
            for ended in [old for old in list(self._open) if old.is_closed()]:
                del self._open[ended]
            proxy = None
            if self._proxy:
                host, port, headers = self._proxy
                proxy = self._httpx.Proxy(f"http://[{host}]:{port}" if ":" in host else f"http://{host}:{port}", headers=headers)
            if self._tls is None:
                self._tls = ssl.create_default_context()
            http = self._open[loop] = self._httpx.AsyncClient(
                # The same authorities and proxy as in Heaven, not httpx's own.
                verify=self._tls, proxy=proxy, trust_env=False,
                limits=self._httpx.Limits(max_connections=None, max_keepalive_connections=_KEEP, keepalive_expiry=_IDLE))
        return http
