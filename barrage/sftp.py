# SPDX-License-Identifier: MIT

"""
A small SFTP version 3 client over an asyncio stream.

It has what a test needs to handle files on a machine, and works on any
stream that an SFTP server answers, such as ``ssh -s sftp`` or an upgraded
varlink connection::

    client = await sftp.Client.open(reader, writer)
    await client.write_bytes("/etc/motd", b"hello\\n")

Errors are ``OSError``, so a missing file raises ``FileNotFoundError``.
"""

import asyncio
import errno
import os
import struct
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Self

_INIT, _VERSION, _OPEN, _CLOSE, _READ, _WRITE = 1, 2, 3, 4, 5, 6
_FSETSTAT, _OPENDIR, _READDIR, _REMOVE, _MKDIR, _RMDIR = 10, 11, 12, 13, 14, 15
_STAT, _RENAME, _EXTENDED = 17, 18, 200
_STATUS, _HANDLE = 101, 102

_OK, _EOF, _NO_SUCH_FILE, _PERMISSION_DENIED, _OP_UNSUPPORTED = 0, 1, 2, 3, 8
_ERRNO = {_NO_SUCH_FILE: errno.ENOENT, _PERMISSION_DENIED: errno.EACCES, _OP_UNSUPPORTED: errno.ENOTSUP}

_READ_FLAG, _WRITE_FLAG, _CREAT, _TRUNC = 0x01, 0x02, 0x08, 0x10
_ATTR_SIZE, _ATTR_UIDGID, _ATTR_PERMISSIONS, _ATTR_ACMODTIME, _ATTR_EXTENDED = 0x1, 0x2, 0x4, 0x8, 1 << 31

_POSIX_RENAME = "posix-rename@openssh.com"
# What OpenSSH's sftp-server takes in one read or write.
_CHUNK = 32768

type PathLike = str | os.PathLike[str]


def _string(value: bytes | str) -> bytes:
    data = value.encode() if isinstance(value, str) else value
    return struct.pack(">I", len(data)) + data


def _path(path: PathLike) -> bytes:
    return _string(os.fspath(path))


def _mode(mode: int) -> bytes:
    return struct.pack(">II", _ATTR_PERMISSIONS, mode)


class _Packet:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._offset = 0

    def u32(self) -> int:
        (value,) = struct.unpack_from(">I", self._data, self._offset)
        self._offset += 4
        return int(value)

    def u64(self) -> int:
        (value,) = struct.unpack_from(">Q", self._data, self._offset)
        self._offset += 8
        return int(value)

    def string(self) -> bytes:
        n = self.u32()
        self._offset += n
        return self._data[self._offset - n : self._offset]

    def at_end(self) -> bool:
        return self._offset >= len(self._data)

    def skip_attrs(self) -> None:
        flags = self.u32()
        if flags & _ATTR_SIZE:
            self.u64()
        for flag, n in ((_ATTR_UIDGID, 2), (_ATTR_PERMISSIONS, 1), (_ATTR_ACMODTIME, 2)):
            if flags & flag:
                for _ in range(n):
                    self.u32()
        if flags & _ATTR_EXTENDED:
            for _ in range(self.u32() * 2):
                self.string()


class Client:
    """An SFTP session. It sends one request at a time.

    A request that is interrupted, for example by a timeout, ends the session.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._id = 0
        self.extensions: dict[str, bytes] = {}

    @classmethod
    async def open(cls, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> Self:
        """Start a session on a stream that an SFTP server answers."""
        client = cls(reader, writer)
        await client._send(_INIT, struct.pack(">I", 3))
        kind, packet = await client._receive()
        if kind != _VERSION or packet.u32() != 3:
            raise ConnectionError("The server does not speak SFTP version 3")
        while not packet.at_end():
            name = packet.string().decode()
            client.extensions[name] = packet.string()
        return client

    async def _send(self, kind: int, payload: bytes) -> None:
        self._writer.write(struct.pack(">IB", len(payload) + 1, kind) + payload)
        await self._writer.drain()

    async def _receive(self) -> tuple[int, _Packet]:
        try:
            (n,) = struct.unpack(">I", await self._reader.readexactly(4))
            body = await self._reader.readexactly(n)
        except asyncio.IncompleteReadError as e:
            raise ConnectionError("SFTP session closed") from e
        return body[0], _Packet(body[1:])

    async def _request(self, kind: int, payload: bytes, path: PathLike) -> tuple[int, _Packet]:
        """Send a request and return its reply. A status other than OK or EOF raises."""
        if self._writer.is_closing():
            raise ConnectionError("SFTP session closed")
        self._id += 1
        try:
            await self._send(kind, struct.pack(">I", self._id) + payload)
            reply, packet = await self._receive()
            if packet.u32() != self._id:
                raise ConnectionError("SFTP reply out of order")
        except BaseException:
            # The reply may still arrive, and the next request would take it for its own.
            self._writer.close()
            raise
        if reply == _STATUS:
            code, message = packet.u32(), packet.string().decode(errors="replace")
            if code not in (_OK, _EOF):
                raise OSError(
                    _ERRNO.get(code, errno.EIO), f"{message} (SFTP status {code})", os.fspath(path)
                )
            return code, packet
        return reply, packet

    @asynccontextmanager
    async def _handle(self, kind: int, payload: bytes, path: PathLike) -> AsyncGenerator[bytes]:
        reply, packet = await self._request(kind, payload, path)
        if reply != _HANDLE:
            raise ConnectionError(f"SFTP reply {reply} where a handle was expected")
        handle = packet.string()
        try:
            yield handle
        finally:
            # The server closes the handles of a session that ended.
            if not self._writer.is_closing():
                await self._request(_CLOSE, _string(handle), path)

    async def read_bytes(self, path: PathLike) -> bytes:
        data = bytearray()
        async with self._handle(_OPEN, _path(path) + struct.pack(">II", _READ_FLAG, 0), path) as handle:
            while True:
                request = _string(handle) + struct.pack(">QI", len(data), _CHUNK)
                reply, packet = await self._request(_READ, request, path)
                if reply == _EOF:
                    return bytes(data)
                data += packet.string()

    async def write_bytes(self, path: PathLike, data: bytes, *, mode: int = 0o644) -> None:
        """Write ``data`` to ``path``, which then has ``mode`` whether it existed or not."""
        flags = struct.pack(">I", _WRITE_FLAG | _CREAT | _TRUNC)
        async with self._handle(_OPEN, _path(path) + flags + _mode(mode), path) as handle:
            # The server's umask applies to a new file, and the mode to an existing one not at all.
            await self._request(_FSETSTAT, _string(handle) + _mode(mode), path)
            for offset in range(0, len(data), _CHUNK):
                chunk = _string(data[offset : offset + _CHUNK])
                await self._request(_WRITE, _string(handle) + struct.pack(">Q", offset) + chunk, path)

    async def exists(self, path: PathLike) -> bool:
        try:
            await self._request(_STAT, _path(path), path)
        except FileNotFoundError:
            return False
        return True

    async def mkdir(self, path: PathLike, *, mode: int = 0o755, parents: bool = False) -> None:
        """Create a directory. With ``parents``, as ``mkdir -p``."""
        if parents:
            parts = os.fspath(path).split("/")
            for i in range(1, len(parts) + 1):
                prefix = "/".join(parts[:i]) or "/"
                if await self.exists(prefix):
                    continue
                try:
                    await self._request(_MKDIR, _path(prefix) + _mode(mode), prefix)
                except OSError:
                    # Somebody else may have been faster. SFTP has no status of its own for that.
                    if not await self.exists(prefix):
                        raise
            return
        await self._request(_MKDIR, _path(path) + _mode(mode), path)

    async def listdir(self, path: PathLike) -> list[str]:
        """Return the names in a directory, sorted, without ``.`` and ``..``."""
        names = []
        async with self._handle(_OPENDIR, _path(path), path) as handle:
            while True:
                reply, packet = await self._request(_READDIR, _string(handle), path)
                if reply == _EOF:
                    break
                for _ in range(packet.u32()):
                    name = packet.string().decode(errors="surrogateescape")
                    packet.string()
                    packet.skip_attrs()
                    if name not in (".", ".."):
                        names.append(name)
        return sorted(names)

    async def unlink(self, path: PathLike) -> None:
        await self._request(_REMOVE, _path(path), path)

    async def rmdir(self, path: PathLike) -> None:
        await self._request(_RMDIR, _path(path), path)

    async def rename(self, source: PathLike, target: PathLike) -> None:
        """Rename ``source`` to ``target``, replacing ``target`` if the server can."""
        # Plain SFTP rename refuses an existing target.
        if _POSIX_RENAME in self.extensions:
            payload = _string(_POSIX_RENAME) + _path(source) + _path(target)
            await self._request(_EXTENDED, payload, source)
        else:
            await self._request(_RENAME, _path(source) + _path(target), source)
