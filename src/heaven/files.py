"""The files of a sandbox, without a command: ``box.fs``."""
from __future__ import annotations

import os
import posixpath
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Coroutine, Iterator, List, Optional, Tuple, Union

from . import _contract, _folder, _wire
from ._core import SandboxCopy, each, each_async
from .client import BLOCKING, NATIVE, block
from .errors import HeavenError


@dataclass(frozen=True)
class SandboxFile:
    """Something at a path in a sandbox."""

    path: str
    #: ``file``, ``directory``, ``symlink`` or ``other``.
    kind: str
    #: In bytes.
    size: int


class _Files:
    """Every operation is one request that names it, except to read or write
    more than one carries. A change carries a key, so a repeat after a lost
    answer does nothing twice."""

    def __init__(self, box: Any):
        self._box = box

    async def _change(self, io: Any, ask: _contract.Request, idempotency_key: Optional[str]) -> None:
        await self._box._send(io, ask, idempotency_key=idempotency_key)

    def _pages(self, io: Any, path: str, query: Optional[str]
               ) -> Callable[[Optional[str]], Coroutine[Any, Any, Tuple[List[SandboxFile], Optional[str]]]]:
        box, path = self._box.id, _wire.file_path(path)
        if query == "":
            raise ValueError("Pass a part of a path to search for. Nothing was sent.")

        async def page(cursor: Optional[str]) -> Tuple[List[SandboxFile], Optional[str]]:
            ask = (_contract.fs_list_request(box, path=path, cursor=cursor, limit=_contract.MAX_PAGE) if query is None else
                   _contract.fs_search_request(box, path=path, query=query, cursor=cursor, limit=_contract.MAX_PAGE))
            reply: _contract.FSPage = await self._box._send(io, ask)
            # A Heaven from before next_cursor sends only next.
            return [_file(entry) for entry in reply["entries"]], reply.get("next_cursor") or reply.get("next")

        return page

    async def _stat(self, io: Any, path: str) -> SandboxFile:
        ask = _contract.fs_stat_request(self._box.id, path=_wire.file_path(path))
        reply: _contract.FSStat = await self._box._send(io, ask)
        return _file(reply["entry"])

    async def _exists(self, io: Any, path: str) -> bool:
        ask = _contract.fs_exists_request(self._box.id, path=_wire.file_path(path))
        reply: _contract.FSExists = await self._box._send(io, ask)
        return reply["exists"]

    async def _mkdir(self, io: Any, path: str, parents: bool, idempotency_key: Optional[str]) -> None:
        ask = _contract.fs_mkdir_request(self._box.id, path=_wire.file_path(path), parents=parents)
        await self._change(io, ask, idempotency_key)

    async def _remove(self, io: Any, path: str, idempotency_key: Optional[str]) -> None:
        await self._change(io, _contract.fs_remove_request(self._box.id, path=_wire.file_path(path)), idempotency_key)

    async def _rename(self, io: Any, path: str, to: str, idempotency_key: Optional[str]) -> None:
        ask = _contract.fs_rename_request(self._box.id, path=_wire.file_path(path), to=_wire.file_path(to))
        await self._change(io, ask, idempotency_key)

    async def _edit(self, io: Any, path: str, old_text: str, new_text: str, expected_sha256: Optional[str],
                    idempotency_key: Optional[str]) -> str:
        if not old_text:
            raise ValueError("old_text cannot be empty. Nothing was sent.")
        ask = _contract.fs_edit_request(self._box.id, path=_wire.file_path(path), old_text=old_text, new_text=new_text,
                                        expected_sha256=expected_sha256)
        reply: _contract.FSEditResult = await self._box._send(io, ask, idempotency_key=idempotency_key)
        return reply["sha256"]

    async def _read(self, io: Any, path: str) -> bytes:
        try:
            content: bytes = await self._box._read_file(io, _wire.file_path(path))
            return content
        except HeavenError as error:
            if error.code not in ("file_refused", "too_large"):
                raise
            refusal = error
        return await self._read_copy(io, path, refusal)

    async def _read_copy(self, io: Any, path: str, refusal: HeavenError) -> bytes:
        """What one answer could not carry. This is apart from ``_read``, whose
        variables the refusal keeps in memory for a while."""
        # It can be too large for one answer, a folder or not there at all.
        there = await self._stat(io, path)
        if there.kind == "directory":
            raise HeavenError(f"{path} is a folder. Copy it with copy_to_local.", code="file_refused", field="path")
        content, changed = await _folder.read(io, self._box._api._client, self._box.id, there.path)
        if changed and len(content) <= _wire.FILE:
            # One that says a wrong size, as in /proc, comes cut off.
            raise refusal
        return content

    async def _write(self, io: Any, path: str, data: Union[str, bytes], idempotency_key: Optional[str]) -> None:
        path, content = _wire.file_path(path), _wire.file_content(data)
        if path.endswith("/"):
            raise ValueError(f"{path!r} ends with a slash, so it names a folder and not a file. Nothing was sent.")
        # The size alone chooses the way. A write that failed can have been
        # made, so it never goes the other way after that.
        if len(content) <= _wire.FILE:
            await self._box._write_file(io, path, content, idempotency_key)
            return
        if idempotency_key is not None:
            raise HeavenError(f"Only a write of up to 1 MiB takes an idempotency_key, and this one has {len(content)} bytes. "
                              "Nothing was sent. Write it without a key, and after a lost answer look at the file.",
                              code="invalid_request", field="idempotency_key", limit=_wire.FILE)
        await _folder.write(io, self._box._api._client, self._box.id, await self._place(io, path), content)

    async def _place(self, io: Any, path: str) -> str:
        """Where a copy has to go to do what a small write does. A copy itself
        follows a link at its path, makes missing folders and takes the ``..``
        after a link for the link's own folder."""
        there = await self._found(io, path)
        if there is None:
            cut = path.rfind("/") + 1
            folder = await self._found(io, path[:cut] or ".")
            if folder is None:
                raise HeavenError(f"The folder above {path} does not exist, so nothing was written. Make it first with mkdir.",
                                  code="path_not_found", field="path")
            return posixpath.join(folder.path, path[cut:])
        if there.kind == "file":
            return there.path
        why = f"There is a {there.kind} and not a file at {path}, so nothing was written."
        if there.kind == "symlink":
            why += " Remove the link first, or write to the file that it leads to."
        raise HeavenError(why, code="file_refused", field="path")

    async def _found(self, io: Any, path: str) -> Optional[SandboxFile]:
        try:
            return await self._stat(io, path)
        except HeavenError as error:
            if error.code != "path_not_found":
                raise
            return None


def _file(entry: _contract.FSEntry) -> SandboxFile:
    return SandboxFile(entry["path"], entry["kind"], entry["size"])


class SandboxFiles(_Files):
    """Reads, writes, copies, lists, searches and changes files in a running
    sandbox. A relative path starts in ``/work``. Use ``box.fs``::

        box.fs.write("notes.txt", "one\\n")
        print(box.fs.read("notes.txt").decode())

    Only ``write``, ``edit`` and the copies replace a file, and nothing here
    puts one in the place of a folder. When ``outcome_unknown``
    is true on the error of a change, it may have been made. The same call
    with the error's ``idempotency_key`` finds out. Only after the code ``outcome_unknown`` that only gets the same answer,
    because the sandbox itself does not know. Look at the path then. The SDK
    never sends a change with a new key by itself, and a new one can make it
    twice."""

    def read(self, path: str) -> bytes:
        """The content of a file of any size. All of it has to fit in this
        program's memory, and :meth:`copy_to_local` needs none. If a program
        writes to the file meanwhile, the result can have a part of that."""
        return block(self._read(BLOCKING, path))

    def write(self, path: str, data: Union[str, bytes], *, idempotency_key: Optional[str] = None) -> None:
        """Make a file with this content, of any size, or replace the one that
        is there. Text is written as UTF-8. The folder must exist, and a
        folder at ``path`` is refused. The file only changes once all of the
        content has arrived, and then only its owner can read it.

        More than 1 MiB goes as a copy, which has two limits. It takes no
        ``idempotency_key``: this raises the code ``invalid_request`` before
        anything is sent. If it ends with the code ``outcome_unknown``, look
        at the path before you write again. And it is refused where a symbolic
        link is at ``path``, which a smaller write replaces."""
        block(self._write(BLOCKING, path, data, idempotency_key))

    def copy_from_local(self, local: Union[str, os.PathLike[str]], remote: str) -> SandboxCopy:
        """Copy a file or a whole folder of this computer into the sandbox, as
        :meth:`Sandbox.upload` does. ``remote`` is its new path, not the
        folder to put it in. Folders above it are made. If the error has
        ``outcome_unknown`` set, look at ``remote`` before you copy again."""
        copied: SandboxCopy = self._box.upload(local, remote)
        return copied

    def copy_to_local(self, remote: str, local: Union[str, os.PathLike[str]]) -> SandboxCopy:
        """Copy a file or a whole folder out of the sandbox, as
        :meth:`Sandbox.download` does. ``local`` is its new path, not the
        folder to put it in. Folders above it are made."""
        copied: SandboxCopy = self._box.download(remote, local)
        return copied

    def list(self, path: str) -> List[SandboxFile]:
        """What is in a folder, but not in the folders below it."""
        return [*self.iterate(path)]

    def search(self, path: str, query: str) -> List[SandboxFile]:
        """Everything below a folder that has ``query`` in its path from
        there. ``query`` is plain text, so ``*`` is only a star, and upper and
        lower case differ."""
        return [*self.iterate(path, query=query)]

    def iterate(self, path: str, *, query: Optional[str] = None) -> Iterator[SandboxFile]:
        """:meth:`list`, or :meth:`search` with a ``query``, but the next page
        is only read once you get to it."""
        return each(self._pages(BLOCKING, path, query))

    def stat(self, path: str) -> SandboxFile:
        """What is at a path. A symbolic link is a ``symlink``, whatever it
        leads to."""
        return block(self._stat(BLOCKING, path))

    def exists(self, path: str) -> bool:
        """Whether anything is at a path."""
        return block(self._exists(BLOCKING, path))

    def mkdir(self, path: str, *, parents: bool = False, idempotency_key: Optional[str] = None) -> None:
        """Make a folder, with ``parents=True`` also the folders above it."""
        block(self._mkdir(BLOCKING, path, parents, idempotency_key))

    def remove(self, path: str, *, idempotency_key: Optional[str] = None) -> None:
        """Remove a file, a link or an empty folder."""
        block(self._remove(BLOCKING, path, idempotency_key))

    def rename(self, path: str, to: str, *, idempotency_key: Optional[str] = None) -> None:
        """Give a file, folder or link another path, where nothing is yet. A
        relative ``to`` starts in ``/work``, not next to ``path``."""
        block(self._rename(BLOCKING, path, to, idempotency_key))

    def edit(self, path: str, old_text: str, new_text: str, *, expected_sha256: Optional[str] = None,
             idempotency_key: Optional[str] = None) -> str:
        """Replace ``old_text``, which has to be in the file exactly once.
        An empty ``new_text`` removes it. With ``expected_sha256`` the file
        only changes if its content still has that digest, in hex. The result
        is the digest of the new content, for the next edit."""
        return block(self._edit(BLOCKING, path, old_text, new_text, expected_sha256, idempotency_key))


class AsyncSandboxFiles(_Files):
    """:class:`SandboxFiles` for an event loop."""

    async def read(self, path: str) -> bytes:
        """The content of a file of any size. All of it has to fit in this
        program's memory, and :meth:`copy_to_local` needs none."""
        return await self._read(NATIVE, path)

    async def write(self, path: str, data: Union[str, bytes], *, idempotency_key: Optional[str] = None) -> None:
        """Make a file with this content, of any size, or replace the one that
        is there. Text is written as UTF-8. The folder must exist. An
        ``idempotency_key`` is for up to 1 MiB. Cancelling a larger write
        changes nothing, unless the file is already being put in place. Then
        it waits a few seconds for that, and if the sandbox does not say so,
        the error has the code ``outcome_unknown``. :meth:`SandboxFiles.write`
        says more."""
        await self._write(NATIVE, path, data, idempotency_key)

    async def copy_from_local(self, local: Union[str, os.PathLike[str]], remote: str) -> SandboxCopy:
        """Copy a file or a whole folder of this computer into the sandbox, as
        :meth:`AsyncSandbox.upload` does. ``remote`` is its new path."""
        copied: SandboxCopy = await self._box.upload(local, remote)
        return copied

    async def copy_to_local(self, remote: str, local: Union[str, os.PathLike[str]]) -> SandboxCopy:
        """Copy a file or a whole folder out of the sandbox, as
        :meth:`AsyncSandbox.download` does. ``local`` is its new path."""
        copied: SandboxCopy = await self._box.download(remote, local)
        return copied

    async def list(self, path: str) -> List[SandboxFile]:
        """What is in a folder, but not in the folders below it."""
        return [entry async for entry in self.iterate(path)]

    async def search(self, path: str, query: str) -> List[SandboxFile]:
        """Everything below a folder that has ``query`` in its path from
        there. ``query`` is plain text, so ``*`` is only a star, and upper and
        lower case differ."""
        return [entry async for entry in self.iterate(path, query=query)]

    def iterate(self, path: str, *, query: Optional[str] = None) -> AsyncIterator[SandboxFile]:
        """:meth:`list`, or :meth:`search` with a ``query``, but the next page
        is only read once you get to it. Use it with ``async for``."""
        return each_async(self._pages(NATIVE, path, query))

    async def stat(self, path: str) -> SandboxFile:
        """What is at a path. A symbolic link is a ``symlink``, whatever it
        leads to."""
        return await self._stat(NATIVE, path)

    async def exists(self, path: str) -> bool:
        """Whether anything is at a path."""
        return await self._exists(NATIVE, path)

    async def mkdir(self, path: str, *, parents: bool = False, idempotency_key: Optional[str] = None) -> None:
        """Make a folder, with ``parents=True`` also the folders above it."""
        await self._mkdir(NATIVE, path, parents, idempotency_key)

    async def remove(self, path: str, *, idempotency_key: Optional[str] = None) -> None:
        """Remove a file, a link or an empty folder."""
        await self._remove(NATIVE, path, idempotency_key)

    async def rename(self, path: str, to: str, *, idempotency_key: Optional[str] = None) -> None:
        """Give a file, folder or link another path, where nothing is yet. A
        relative ``to`` starts in ``/work``, not next to ``path``."""
        await self._rename(NATIVE, path, to, idempotency_key)

    async def edit(self, path: str, old_text: str, new_text: str, *, expected_sha256: Optional[str] = None,
                   idempotency_key: Optional[str] = None) -> str:
        """Replace ``old_text``, which has to be in the file exactly once.
        An empty ``new_text`` removes it. With ``expected_sha256`` the file
        only changes if its content still has that digest, in hex. The result
        is the digest of the new content, for the next edit."""
        return await self._edit(NATIVE, path, old_text, new_text, expected_sha256, idempotency_key)
