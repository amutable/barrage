# SPDX-License-Identifier: MIT

"""Tests for :mod:`barrage.sftp`, against OpenSSH's ``sftp-server`` when the host has one."""

import asyncio
import os
import shutil
import struct
import tempfile
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from barrage import AsyncTestCase, SkipTest, sftp

_SERVERS = ["/usr/libexec/openssh/sftp-server", "/usr/lib/openssh/sftp-server", "/usr/lib/ssh/sftp-server"]
SFTP_SERVER = next((s for s in _SERVERS if os.access(s, os.X_OK)), shutil.which("sftp-server"))


@asynccontextmanager
async def _session() -> AsyncGenerator[tuple[sftp.Client, Path]]:
    if SFTP_SERVER is None:
        raise SkipTest("no sftp-server on this host")
    with tempfile.TemporaryDirectory() as tmp:
        proc = await asyncio.create_subprocess_exec(
            SFTP_SERVER, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
        )
        assert proc.stdin is not None and proc.stdout is not None
        try:
            yield await sftp.Client.open(proc.stdout, proc.stdin), Path(tmp)
        finally:
            proc.stdin.close()
            await proc.wait()


class TestClient(AsyncTestCase, concurrent=True):
    async def test_write_read(self) -> None:
        async with _session() as (client, tmp):
            data = os.urandom(100_000)
            await client.write_bytes(tmp / "f", data, mode=0o600)
            self.assertEqual(await client.read_bytes(tmp / "f"), data)
            self.assertEqual((tmp / "f").stat().st_mode & 0o777, 0o600)
            await client.write_bytes(tmp / "f", b"short", mode=0o664)
            self.assertEqual((tmp / "f").read_bytes(), b"short")
            self.assertEqual((tmp / "f").stat().st_mode & 0o777, 0o664)
            self.assertEqual(await client.read_bytes(tmp / "f"), b"short")
            await client.write_bytes(tmp / "empty", b"")
            self.assertEqual(await client.read_bytes(tmp / "empty"), b"")

    async def test_missing(self) -> None:
        async with _session() as (client, tmp):
            self.assertFalse(await client.exists(tmp / "nope"))
            with self.assertRaises(FileNotFoundError):
                await client.read_bytes(tmp / "nope")
            with self.assertRaises(FileNotFoundError):
                await client.unlink(tmp / "nope")

    async def test_directories(self) -> None:
        async with _session() as (client, tmp):
            await client.mkdir(tmp / "a" / "b" / "c", parents=True)
            await client.mkdir(tmp / "a" / "b" / "c", parents=True)
            with self.assertRaises(OSError):
                await client.mkdir(tmp / "a")
            await client.mkdir(tmp / "a" / "d", mode=0o700)
            self.assertEqual((tmp / "a" / "d").stat().st_mode & 0o777, 0o700)
            (tmp / "a" / "file").write_text("x")
            self.assertEqual(await client.listdir(tmp / "a"), ["b", "d", "file"])
            await client.unlink(tmp / "a" / "file")
            await client.rmdir(tmp / "a" / "d")
            self.assertEqual(await client.listdir(tmp / "a"), ["b"])
            self.assertTrue(await client.exists(tmp / "a" / "b" / "c"))

    async def test_mkdir_parents_concurrently(self) -> None:
        async with _session() as (one, tmp), _session() as (two, _):
            for i in range(20):
                path = tmp / str(i) / "a" / "b"
                await asyncio.gather(*(c.mkdir(path, parents=True) for c in (one, two)))
                self.assertTrue(path.is_dir())

    async def test_rename_replaces(self) -> None:
        async with _session() as (client, tmp):
            (tmp / "a").write_text("new")
            (tmp / "b").write_text("old")
            await client.rename(tmp / "a", tmp / "b")
            self.assertEqual((tmp / "b").read_text(), "new")
            self.assertFalse((tmp / "a").exists())

    async def test_plain_rename(self) -> None:
        async with _session() as (client, tmp):
            client.extensions.clear()
            (tmp / "a").write_text("new")
            (tmp / "b").write_text("old")
            with self.assertRaises(OSError):
                await client.rename(tmp / "a", tmp / "b")
            await client.rename(tmp / "a", tmp / "c")
            self.assertEqual((tmp / "c").read_text(), "new")


class TestInterrupted(AsyncTestCase, concurrent=True):
    async def test_timeout(self) -> None:
        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            # Opens a file and then hangs, as a guest might.
            async def reply(kind: int, body: bytes) -> None:
                (n,) = struct.unpack(">I", await reader.readexactly(4))
                request = await reader.readexactly(n)
                body = body if kind == sftp._VERSION else request[1:5] + body
                writer.write(struct.pack(">IB", len(body) + 1, kind) + body)

            await reply(sftp._VERSION, struct.pack(">I", 3))
            await reply(sftp._HANDLE, sftp._string("handle"))
            await reader.read()
            writer.close()

        with tempfile.TemporaryDirectory() as tmp:
            async with await asyncio.start_unix_server(serve, f"{tmp}/socket"):
                client = await sftp.Client.open(*await asyncio.open_unix_connection(f"{tmp}/socket"))
                async with asyncio.timeout(10):
                    with self.assertRaises(TimeoutError):
                        async with asyncio.timeout(0.1):
                            await client.read_bytes("/f")
                    with self.assertRaises(ConnectionError):
                        await client.exists("/f")
