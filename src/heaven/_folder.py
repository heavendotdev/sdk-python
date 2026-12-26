"""Copies a file or folder as one gzip-compressed tar stream, in the same form
as the hvn CLI and the sandbox. It keeps links, permissions and times.

Whatever a stream or the links in the local folder say, nothing is written
outside the folder that the caller named. A stream is read to its end and
checked before anything changes. Every parent in it is a folder of its own,
links are written last, and no link in the local folder is followed.
"""
from __future__ import annotations

import asyncio
import contextlib
import gzip
import hashlib
import io
import math
import os
import re
import stat
import tarfile
import time
import unicodedata
import uuid
import zlib
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, BinaryIO, Callable, Coroutine, Deque, Dict, Iterator, List, Optional, Set, Tuple, TypeVar, Union, cast

from . import _contract, _wire
from ._core import SandboxCopy
from .client import BLOCKING, GRACE, NATIVE, RECONNECT, block, outlast, send
from .errors import HeavenError

# Every chunk of a stream but the last has this size.
_CHUNK = _wire.PART
# How many chunks are on their way at once.
_AT_ONCE = 4
# Files up to this size are read before they are sent, so one that changes
# meanwhile is read again.
_SMALL = 1024 * 1024
_WINDOWS = os.name == "nt"

_BAD_NAME = "has a name that this copy cannot carry"
_NOT_EMPTY = "is a folder with files in it, where the copy has a file or a link"
_MOVED = "was replaced by another program during the copy"
_INVALID = "is not valid in a folder copy"

# Windows gives some names another meaning, such as con, a:b or a dot at the end.
_WINDOWS_NAME = re.compile(
    r"""[\\:<>"|?*\x00-\x1f]|[. ]\Z|^(con|prn|aux|nul|conin\$|conout\$|(com|lpt)[0-9\u00b9\u00b2\u00b3])\s*(\.|\Z)""", re.I)

_T = TypeVar("_T")
_A = TypeVar("_A")


def _refuse(name: str, why: str) -> HeavenError:
    return HeavenError(f"{name} {why}.", code="file_refused")


def _look(path: str) -> Optional[os.stat_result]:
    """What is at a path, without following a link there."""
    try:
        return os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return None


def _is_folder(found: Optional[os.stat_result]) -> bool:
    """A real folder. A junction on Windows is a link that calls itself one."""
    return found is not None and stat.S_ISDIR(found.st_mode) and not getattr(found, "st_reparse_tag", 0) & 0x20000000


class _Names:
    """What a stream may say, whoever made it: each name once, and only below
    a folder of the same stream."""

    def __init__(self) -> None:
        self._folder: Dict[str, bool] = {}

    def add(self, entry: tarfile.TarInfo) -> str:
        first = not self._folder
        name = entry.name
        if first:
            fits = name == "." and not entry.issym()
        else:
            fits = name != "." and name not in self._folder and self._folder.get(_parent(name), False)
        sound = entry.size >= 0 and not entry.issparse() and abs(entry.mtime) < 2**40
        if not fits or not sound or entry.issym() and (not entry.linkname or entry.size):
            raise _refuse(name, _INVALID)
        if not first and any(part in ("", ".", "..") or "\0" in part or _WINDOWS and _WINDOWS_NAME.search(part)
                             for part in name.split("/")):
            raise _refuse(name, _BAD_NAME)
        self._folder[name] = entry.isdir()
        return name


class _Entry(tarfile.TarInfo):
    """Refuses a header that no copy has, before ``tarfile`` acts on it."""

    @classmethod
    def frombuf(cls, buf: Any, encoding: str, errors: str) -> _Entry:
        entry = super().frombuf(buf, encoding, errors)
        kinds = (tarfile.REGTYPE, tarfile.AREGTYPE, tarfile.DIRTYPE, tarfile.SYMTYPE, tarfile.XHDTYPE)
        if entry.type not in kinds or entry.type == tarfile.XHDTYPE and entry.size > 1024 * 1024:
            raise _refuse(entry.name, _INVALID)
        return entry


def _parent(name: str) -> str:
    return name.rpartition("/")[0] or "."


# ---- Reading a local file or folder


class _Exactly(io.RawIOBase):
    """A file of a known size. One that becomes shorter ends the copy."""

    def __init__(self, file: BinaryIO, name: str, size: int):
        self._file, self._name, self._left = file, name, size

    def read(self, size: int = -1) -> bytes:
        part = self._file.read(self._left if size < 0 else min(size, self._left))
        if not part and self._left:
            raise _refuse(self._name, "became shorter while it was read. Copy it again once nothing writes to it")
        self._left -= len(part)
        return part


class _Packer:
    """Writes the tar stream of a file or folder. It never follows a link
    inside the folder."""

    def __init__(self, tar: tarfile.TarFile):
        self._tar = tar
        self.files = 0
        self.skipped: List[str] = []
        self.changed: List[str] = []

    def pack(self, source: str) -> SandboxCopy:
        found = os.stat(source)
        if stat.S_ISDIR(found.st_mode):
            self._pack_folder(".", source, found)
        elif stat.S_ISREG(found.st_mode):
            self._pack_file(".", source, found)
        else:
            raise _refuse(source, "is not a file or a folder")
        return SandboxCopy(self.files, self.skipped, self.changed)

    def pack_content(self, data: bytes) -> SandboxCopy:
        """``data`` as a file for its owner alone, like one that Heaven
        writes in one request."""
        entry = tarfile.TarInfo(".")
        entry.size, entry.mode, entry.mtime = len(data), 0o600, round(time.time(), 6)
        self._tar.addfile(entry, io.BytesIO(data))
        return SandboxCopy(1, [], [])

    def _add(self, name: str, kind: bytes, found: os.stat_result, size: int = 0, target: str = "",
             content: Optional[Any] = None) -> None:
        entry = tarfile.TarInfo(name)
        entry.type, entry.size, entry.linkname = kind, size, target
        entry.mode = stat.S_IMODE(found.st_mode) & (0o755 if _WINDOWS else 0o777)
        entry.mtime = round(found.st_mtime, 6)
        self._tar.addfile(entry, content)
        self._tar.members.clear()  # it would keep one for every file

    def _pack_folder(self, name: str, path: str, found: os.stat_result) -> None:
        self._add(name, tarfile.DIRTYPE, found)
        try:
            names = sorted(os.listdir(path))
        except (FileNotFoundError, NotADirectoryError):
            return  # it went away
        for base in names:
            child, below = base if name == "." else f"{name}/{base}", os.path.join(path, base)
            if _WINDOWS and _WINDOWS_NAME.search(base):
                raise _refuse(child, _BAD_NAME)
            now = _look(below)
            if now is None:
                continue
            if _is_folder(now):
                self._pack_folder(child, below, now)
            elif stat.S_ISREG(now.st_mode):
                self._pack_file(child, below, now)
            elif stat.S_ISLNK(now.st_mode):
                with contextlib.suppress(FileNotFoundError):
                    self._add(child, tarfile.SYMTYPE, now, target=os.readlink(below))
                    self.files += 1
            else:
                self.skipped.append(child)

    def _pack_file(self, name: str, path: str, listed: os.stat_result) -> None:
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
        if name != ".":
            flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            handle = os.open(path, flags)
        except FileNotFoundError:
            return
        except OSError:
            if name != "." and not stat.S_ISREG((_look(path) or listed).st_mode):
                self.changed.append(name)  # a link took its place
                return
            raise
        with os.fdopen(handle, "rb") as file:
            found = os.fstat(file.fileno())
            if name != "." and found.st_ino != listed.st_ino:
                now = _look(path)
                if now is None or not stat.S_ISREG(now.st_mode) or now.st_ino != found.st_ino:
                    self.changed.append(name)
                    return
            if found.st_size <= _SMALL:
                for _ in range(3):
                    before = found
                    file.seek(0)
                    data = file.read(before.st_size + 1)
                    found = os.fstat(file.fileno())
                    same = _unchanged(before, found) and len(data) == before.st_size
                    if same:
                        break
                self._add(name, tarfile.REGTYPE, found, len(data), content=io.BytesIO(data))
            else:
                self._add(name, tarfile.REGTYPE, found, found.st_size, content=_Exactly(file, name, found.st_size))
                same = _unchanged(found, os.fstat(file.fileno()))
        self.files += 1
        if not same:
            self.changed.append(name)


def _unchanged(before: os.stat_result, now: os.stat_result) -> bool:
    return (before.st_size, before.st_mtime_ns) == (now.st_size, now.st_mtime_ns)


# ---- Writing a local file or folder


@contextlib.contextmanager
def _entries(staged: Union[str, BinaryIO]) -> Iterator[Iterator[Tuple[tarfile.TarInfo, tarfile.TarFile]]]:
    def each(tar: tarfile.TarFile) -> Iterator[Tuple[tarfile.TarInfo, tarfile.TarFile]]:
        while True:
            entry = tar.next()
            if entry is None:
                return
            yield entry, tar
            tar.members.clear()  # it would keep one for every file

    try:
        with gzip.open(staged) as plain, tarfile.open(fileobj=plain, mode="r|", tarinfo=_Entry, encoding="utf-8",
                                                      errors="surrogateescape") as tar:
            yield each(tar)
    except (tarfile.TarError, EOFError, gzip.BadGzipFile, zlib.error) as error:
        raise _refuse("The copy", "is damaged") from error


def _check(staged: str, target: str, files: int) -> None:
    """Read the whole stream, with its number of files, and compare it with
    what is at ``target``, so that a copy which cannot work changes
    nothing."""
    names = _Names()
    real: Set[str] = set()  # folders of the stream that are there already
    with _entries(staged) as entries:
        for entry, _ in entries:
            name = names.add(entry)
            files -= not entry.isdir()
            if name == ".":
                if os.path.exists(target):
                    if not (os.path.isdir(target) if entry.isdir() else os.path.isfile(target)):
                        raise _refuse(target, "is not a folder" if entry.isdir() else "is not a file")
                    if entry.isdir():
                        real.add(".")
                continue
            path = os.path.join(target, name)
            if _parent(name) not in real or not _is_folder(_look(path)):
                continue
            if entry.isdir():
                real.add(name)
            elif os.listdir(path):
                raise _refuse(name, _NOT_EMPTY)
    if files:
        raise _refuse("The copy", "is not complete")


def _dress(path: str, entry: tarfile.TarInfo) -> None:
    """Give a file or folder its mode and time."""
    os.chmod(path, entry.mode & 0o777)
    modified = round(entry.mtime * 1_000_000) * 1000
    os.utime(path, ns=(modified, modified))


class _Unpacker:
    """Writes a stream that ``_check`` has accepted. Each file takes its name
    only once it is complete."""

    def __init__(self) -> None:
        self.root = ""
        # The folders of this copy, by their identity on the disk. Not every
        # system can open a file below an open folder. So before and after
        # something is made in a folder, its path must still lead to that
        # same folder.
        self._known: Dict[str, Optional[Tuple[int, int]]] = {}
        # The names that were written, by what they have in common, and the
        # names that were left out.
        self._written: Dict[str, List[str]] = {}
        self._left: Set[str] = set()
        self.files = 0
        self.skipped: List[str] = []

    def unpack(self, staged: str, target: str) -> None:
        names = _Names()
        folders: List[Tuple[str, tarfile.TarInfo]] = []
        links: List[Tuple[str, tarfile.TarInfo]] = []
        with _entries(staged) as entries:
            for entry, tar in entries:
                name = names.add(entry)
                if name == ".":
                    made = entry.isdir() and not os.path.isdir(target)
                    if made:
                        os.mkdir(target, 0o700)
                        folders.append((name, entry))
                    # The name can be a link to the file, as for any other program.
                    real = os.path.realpath(target)
                    self.root = real if entry.isdir() else os.path.dirname(real)
                    self._known["."] = self._identity(".")
                    if entry.isreg():
                        self._file(os.path.basename(real), entry, tar)
                elif _parent(name) in self._left or not entry.issym() and self._taken(name) and not (
                        entry.isdir() and _is_folder(_look(self._at(name)))):  # two folders become one
                    self._leave(name)
                elif entry.isdir():
                    self._folder(name)
                    folders.append((name, entry))
                elif entry.issym():
                    links.append((name, entry))
                else:
                    self._file(name, entry, tar)
        # Links come last, so nothing in the stream is ever written through one.
        for name, entry in links:
            if self._taken(name):
                self._leave(name)
            else:
                self._link(name, entry.linkname)
        # Folders get their own mode and time after everything inside them.
        for name, entry in reversed(folders):
            self._still(name)
            _dress(self._at(name), entry)

    def _at(self, name: str) -> str:
        return os.path.join(self.root, name) if name != "." else self.root

    def _identity(self, name: str) -> Optional[Tuple[int, int]]:
        found = _look(self._at(name))
        return (found.st_dev, found.st_ino) if found is not None and _is_folder(found) else None

    def _taken(self, name: str) -> bool:
        """Whether an earlier name of the stream has the place of this one.
        macOS and Windows give README and readme one place, and macOS both
        ways to write an accent. The disk decides about names that are alike."""
        alike = unicodedata.normalize("NFD", unicodedata.normalize("NFD", name).casefold())
        earlier = self._written.setdefault(alike, [])
        found = _look(self._at(name)) if earlier else None
        if found is not None:
            for other in earlier:
                there = _look(self._at(other))
                if there is not None and os.path.samestat(there, found):
                    return True
        earlier.append(name)
        return False

    def _leave(self, name: str) -> None:
        """Write nothing under this name. What is below a folder that is left
        goes with it and is not named."""
        if _parent(name) not in self._left:
            self.skipped.append(name)
        self._left.add(name)

    def _still(self, name: str) -> None:
        if self._known[name] is None or self._identity(name) != self._known[name]:
            raise _refuse(self._at(name), _MOVED)

    def _folder(self, name: str) -> None:
        self._still(_parent(name))
        path = self._at(name)
        found = _look(path)
        if found is not None and not _is_folder(found):
            os.unlink(path)
            found = None
        if found is None:
            os.mkdir(path, 0o700)
        elif found.st_mode & 0o700 != 0o700:
            os.chmod(path, stat.S_IMODE(found.st_mode) | 0o700)
        self._known[name] = self._identity(name)

    @contextlib.contextmanager
    def _temporary(self, name: str) -> Iterator[str]:
        """A path beside ``name`` for what takes its name once it is done."""
        made = os.path.join(self._at(_parent(name)), f".heaven-{uuid.uuid4()}")
        self._still(_parent(name))
        try:
            yield made
            self._still(_parent(name))
            if _is_folder(_look(self._at(name))):
                try:
                    os.rmdir(self._at(name))  # only an empty one goes
                except OSError:
                    raise _refuse(name, _NOT_EMPTY) from None
            os.replace(made, self._at(name))
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(made)
            raise
        self.files += 1

    def _file(self, name: str, entry: tarfile.TarInfo, tar: tarfile.TarFile) -> None:
        with self._temporary(name) as made:
            with open(made, "xb", opener=lambda path, flags: os.open(path, flags, 0o600)) as file:
                there = _look(made)
                if there is None or there.st_ino != os.fstat(file.fileno()).st_ino:
                    raise _refuse(self._at(name), _MOVED)
                self._still(_parent(name))
                content = tar.extractfile(entry)
                while content is not None:
                    part = content.read(256 * 1024)
                    if not part:
                        break
                    file.write(part)
            _dress(made, entry)

    def _link(self, name: str, target: str) -> None:
        with contextlib.suppress(_NoLinks), self._temporary(name) as made:
            try:
                os.symlink(target, made)
            except OSError:
                if not _WINDOWS:
                    raise
                self.skipped.append(name)  # Windows lets few accounts make one
                raise _NoLinks from None


class _NoLinks(Exception):
    pass


# ---- The copy


_LOOK = "The sandbox may have replaced files, so look at them before you try again."


class _Copy:
    """One copy, which the sandbox knows by its ID. It knows a repeated step
    by its offset, so a lost answer does no harm. The disk work always runs
    in one thread that waits for the steps with ``now`` and ``later``. Who
    sends them differs: this class does, from threads of its own."""

    io: Any = BLOCKING

    def __init__(self, client: Any, sandbox: str, direction: str, remote: str):
        self._client, self._sandbox = client, sandbox
        self._transfer = {"id": str(uuid.uuid4()), "direction": direction, "path": remote}
        self._run: Optional[str] = None
        #: When the steps have to end, once the copy was stopped.
        self._end = math.inf
        #: Whether the sandbox can be putting files in place, because the
        #: commit of an upload is on its way.
        self.placing = False
        self._senders: Optional[ThreadPoolExecutor] = None

    def now(self, step: Coroutine[Any, Any, _T]) -> _T:
        """The answer to a step."""
        return block(step)

    def later(self, step: Coroutine[Any, Any, _T]) -> Future[_T]:
        """Send a step while the caller goes on."""
        if self._senders is None:
            self._senders = ThreadPoolExecutor(_AT_ONCE, thread_name_prefix="heaven-copy")
        return self._senders.submit(block, step)

    def __enter__(self) -> _Copy:
        return self

    def __exit__(self, kind: Any, *exc: Any) -> None:
        if kind is not None:
            self._end = time.monotonic()
            self.now(self.abort())
        if self._senders:
            self._senders.shutdown()

    def _going_on(self) -> float:
        left = self._end - time.monotonic()
        if left <= 0:
            raise HeavenError("The copy was stopped.", code="file_refused", outcome_unknown=self.placing)
        return min(left, RECONNECT)

    async def _step(self, step: str, data: Optional[bytes] = None, *, remaining: Optional[Callable[[], float]] = None,
                    **fields: Any) -> Dict[str, Any]:
        transfer = cast(_contract.TransferStep, {**self._transfer, "step": step, **fields})
        ask = _contract.transfer_request(self._sandbox, transfer=transfer, data=data, run=self._run)
        # A caller cannot send a step again, so its key would not help them.
        repeat = _LOOK if self.placing else "Try again."
        reply: Dict[str, Any] = await send(self.io, self._client, ask, remaining=remaining or self._going_on,
                                           reconnect=RECONNECT if self._run else 0, repeat=repeat)
        self._run = reply["run"]
        return reply

    async def start(self) -> None:
        await self._step("start")

    async def send(self, offset: int, data: bytes) -> None:
        await self._step("chunk", data, offset=offset)

    async def receive(self, offset: int) -> Tuple[bytes, bool]:
        """The chunk at an offset, and whether more follows."""
        while True:
            reply = await self._step("chunk", offset=offset)
            # Nothing yet means that the sandbox still reads its files.
            if reply.get("data") or not reply.get("growing"):
                return _contract.decoded(reply.get("data") or "", "base64"), bool(reply.get("growing"))

    async def commit(self, digest: str) -> Dict[str, Any]:
        """Have the sandbox check the stream and, for an upload, put it in
        place."""
        self.placing = self._transfer["direction"] == "unpack"
        begun = False
        try:
            while True:
                reply = await self._step("commit", digest=digest)
                if not reply.get("growing"):
                    # The copy is over, so nothing is left to abort.
                    self.placing, self._run = False, None
                    return reply
                begun = self.placing
        except HeavenError as error:
            if begun and not error.outcome_unknown:
                # The commit had begun, and this is only about asking again.
                error.outcome_unknown, error.message = True, f"{error.message} {_LOOK}"
                error.args = (error.message,)
            self.placing = self.placing and error.outcome_unknown
            raise

    async def abort(self) -> None:
        """Let the sandbox forget the copy."""
        if self._run:
            end = time.monotonic() + 5
            with contextlib.suppress(Exception):
                await self._step("abort", remaining=lambda: max(0.1, end - time.monotonic()))


class _LoopCopy(_Copy):
    """A copy whose steps are sent by an event loop. Only its disk work, which
    no event loop can do, has a thread."""

    io = NATIVE

    def __init__(self, *args: Any):
        super().__init__(*args)
        self._loop = asyncio.get_running_loop()
        self._sending: Set[Optional[asyncio.Task[Any]]] = set()

    def now(self, step: Coroutine[Any, Any, _T]) -> _T:
        return self.later(step).result()

    def later(self, step: Coroutine[Any, Any, _T]) -> Future[_T]:
        return asyncio.run_coroutine_threadsafe(self._known(step), self._loop)

    async def _known(self, step: Coroutine[Any, Any, _T]) -> _T:
        """A step that ``stop`` can end. Both run in the event loop, so a step
        is known before it looks at ``_end``, or begins after that was set."""
        task = asyncio.current_task()
        self._sending.add(task)
        try:
            return await step
        finally:
            self._sending.discard(task)

    def stop(self) -> None:
        """End the steps under way, so that the thread ends the copy. Once a
        commit is on its way the sandbox goes on with it whatever happens
        here, so that has a little longer to be known."""
        grace = GRACE if self.placing else 0
        self._end = time.monotonic() + grace
        self._loop.call_later(grace, lambda: [task.cancel() for task in list(self._sending) if task])


class _Chunks(io.RawIOBase):
    """Takes the stream and sends it in chunks, a few at once."""

    def __init__(self, copy: _Copy):
        self._copy = copy
        self._sending: Deque[Future[None]] = deque()
        self._part = bytearray()
        self._offset = 0
        self._failed = False
        self.sum = hashlib.sha256()

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        if self._failed:
            return len(data)  # gzip writes its end whatever happened
        self.sum.update(data)
        self._part += data
        while len(self._part) >= _CHUNK:
            self._send(bytes(self._part[:_CHUNK]))
            del self._part[:_CHUNK]
        return len(data)

    def _send(self, chunk: bytes) -> None:
        while len(self._sending) >= _AT_ONCE:
            self._settle()
        self._sending.append(self._copy.later(self._copy.send(self._offset, chunk)))
        self._offset += len(chunk)

    def _settle(self) -> None:
        try:
            self._sending.popleft().result()
        except BaseException:
            self._failed = True
            raise

    def finish(self) -> str:
        if self._part:
            self._send(bytes(self._part))
        while self._sending:
            self._settle()
        return self.sum.hexdigest()


class _Arriving(io.RawIOBase):
    """The stream of a sandbox as a file to read, with its digest."""

    def __init__(self, copy: _Copy):
        self._chunks = _arriving(copy)
        self._part = memoryview(b"")
        self.sum = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        while not self._part:
            chunk = next(self._chunks, None)
            if chunk is None:
                return 0
            self.sum.update(chunk)
            self._part = memoryview(chunk)
        size = min(len(buffer), len(self._part))
        buffer[:size], self._part = self._part[:size], self._part[size:]
        return size


def _arriving(copy: _Copy) -> Iterator[bytes]:
    """The chunks of the sandbox's stream in order. A few are asked for at
    once."""
    asked: Deque[Future[Tuple[bytes, bool]]] = deque()
    offset, more = 0, True
    while more:
        while len(asked) < _AT_ONCE:
            asked.append(copy.later(copy.receive(offset)))
            offset += _CHUNK
        data, more = asked.popleft().result()
        yield data
    for late in asked:
        late.exception()  # past the end


def _upload(copy: _Copy, pack: Callable[[_Packer], SandboxCopy]) -> SandboxCopy:
    with copy:
        copy.now(copy.start())
        chunks = _Chunks(copy)
        with gzip.GzipFile(fileobj=chunks, mode="wb", compresslevel=1, mtime=0) as plain, tarfile.open(
                fileobj=plain, mode="w|", format=tarfile.PAX_FORMAT, encoding="utf-8", errors="surrogateescape") as tar:
            report = pack(_Packer(tar))
        written = copy.now(copy.commit(chunks.finish())).get("files", 0)
        if written != report.files:
            raise _refuse("The copy", f"is not complete: the sandbox wrote {written} of {report.files} files")
        return report


def _download(copy: _Copy, local: str) -> SandboxCopy:
    target = os.path.abspath(local)
    # The whole stream waits beside the target, so a copy that fails changes
    # nothing.
    staged = os.path.join(os.path.dirname(target), f".heaven-{uuid.uuid4()}.part")
    try:
        with copy:
            copy.now(copy.start())
            os.makedirs(os.path.dirname(target), exist_ok=True)
            digest = hashlib.sha256()
            with open(staged, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as part:
                for data in _arriving(copy):
                    digest.update(data)
                    part.write(data)
            reply = copy.now(copy.commit(digest.hexdigest()))
            _check(staged, target, reply.get("files", 0))
            unpacker = _Unpacker()
            unpacker.unpack(staged, target)
            return SandboxCopy(unpacker.files, unpacker.skipped + reply.get("skipped", []), reply.get("changed", []))
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(staged)


@contextlib.contextmanager
def _one_file(copy: _Copy) -> Iterator[None]:
    """Have an error say what became of the file. Each step is a change with
    a key, but only the commit of an upload changes the file, and no key finds
    out whether it did."""
    try:
        yield
    except HeavenError as error:
        if copy.placing:
            raise HeavenError("The sandbox did not confirm the write, so the file may have been written. Look at the path before "
                              "you write it again.", code="outcome_unknown") from error
        error.outcome_unknown, error.idempotency_key = False, None
        raise


def _read(copy: _Copy, path: str) -> Tuple[bytes, bool]:
    """The content of a file, and whether it changed meanwhile. It is never on
    this computer's disk, and nobody gets it before its digest was compared."""
    data: Optional[bytes] = None
    with copy:
        copy.now(copy.start())
        arriving, names = _Arriving(copy), _Names()
        stream = io.BufferedReader(arriving)
        with _entries(stream) as entries:
            for entry, tar in entries:
                names.add(entry)
                content = tar.extractfile(entry)
                if content is None:
                    # The first chunk says so. What is in it is not read.
                    raise _refuse(path, "leads to a folder. Copy it with copy_to_local")
                data = content.read()
        while stream.read(_CHUNK):
            pass  # what follows the file, for the digest
        reply = copy.now(copy.commit(arriving.sum.hexdigest()))
    if data is None or reply.get("files", 0) != 1:
        raise _refuse("The copy", "is not complete")
    return data, bool(reply.get("changed"))


async def write(io: Any, client: Any, sandbox: str, path: str, data: bytes) -> None:
    """Put a file of any size in place, once all of it has arrived."""
    await _copied(io, _upload, client, sandbox, "unpack", path, lambda packer: packer.pack_content(data))


async def read(io: Any, client: Any, sandbox: str, path: str) -> Tuple[bytes, bool]:
    """The content of a file of any size, and whether it changed meanwhile."""
    return await _copied(io, _read, client, sandbox, "pack", path, path)


async def _copied(io: Any, work: Callable[[Any, _A], _T], client: Any, sandbox: str, direction: str, path: str, what: _A) -> _T:
    copy = (_LoopCopy if io is NATIVE else _Copy)(client, sandbox, direction, path)
    with _one_file(copy):
        return await _in_loop(work, copy, what) if isinstance(copy, _LoopCopy) else work(copy, what)


def upload(client: Any, sandbox: str, local: str, remote: str) -> SandboxCopy:
    os.stat(local)
    return _upload(_Copy(client, sandbox, "unpack", remote), lambda packer: packer.pack(local))


def download(client: Any, sandbox: str, remote: str, local: str) -> SandboxCopy:
    return _download(_Copy(client, sandbox, "pack", remote), local)


async def upload_async(client: Any, sandbox: str, local: str, remote: str) -> SandboxCopy:
    os.stat(local)
    return await _in_loop(_upload, _LoopCopy(client, sandbox, "unpack", remote), lambda packer: packer.pack(local))


async def download_async(client: Any, sandbox: str, remote: str, local: str) -> SandboxCopy:
    return await _in_loop(_download, _LoopCopy(client, sandbox, "pack", remote), local)


async def _in_loop(work: Callable[[_LoopCopy, _A], _T], copy: _LoopCopy, what: _A) -> _T:
    # A thread of its own: many copies in the loop's shared threads would hold
    # up everything else that needs one.
    disk = ThreadPoolExecutor(1, thread_name_prefix="heaven-copy")
    try:
        done = asyncio.wrap_future(disk.submit(work, copy, what))
        try:
            await asyncio.wait({done})
        except asyncio.CancelledError:
            # The thread sees its steps end and cleans up. Files that are
            # being put in place are finished first.
            copy.stop()
            await outlast(done)
            error = done.exception()
            if error is not None and copy.placing:
                raise HeavenError("The copy was cancelled while the sandbox put its files in place, and it did not say that "
                                  "it has ended. Files may have been replaced, and it can still go on. Look at them before "
                                  "you copy again.", code="no_answer", outcome_unknown=True) from error
            raise  # The error is only that the copy was stopped.
        return done.result()
    finally:
        disk.shutdown(wait=False)
