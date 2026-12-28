# SPDX-License-Identifier: MIT

"""Tests for the parts of :mod:`barrage.systemd` that need no guest."""

import asyncio
import socket
import tempfile
import typing
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from barrage import AsyncTestCase
from barrage.systemd import (
    Machine,
    SshTransport,
    Transport,
    VarlinkHttpTransport,
    _CommandError,
    _exit_status,
    _quote,
    journal_text,
)
from barrage.varlink import Connection


class _FakeTransport(SshTransport):
    """Answers any call with ``replies``, and then goes quiet."""

    def __init__(self, replies: bytes) -> None:
        super().__init__([])
        self._replies = replies

    @asynccontextmanager
    async def varlink(self, interface: str) -> AsyncGenerator[Connection]:
        ours, theirs = socket.socketpair()
        with theirs:
            theirs.sendall(self._replies)
            reader, writer = await asyncio.open_unix_connection(sock=ours)
            try:
                yield Connection(reader, writer)
            finally:
                writer.close()


class TestMachine(AsyncTestCase, concurrent=True):
    async def test_no_transport(self) -> None:
        with self.assertRaises(RuntimeError) as cm:
            await Machine().boot_id()
        self.assertIn("no transport", str(cm.exception))

    async def test_more(self) -> None:
        machine = Machine(
            _FakeTransport(b'{"parameters": {"n": 1}, "continues": true}\0{"parameters": {"n": 2}}\0')
        )
        self.assertEqual([r async for r in machine.more("org.example.Count")], [{"n": 1}, {"n": 2}])

    async def test_more_timeout(self) -> None:
        machine = Machine(_FakeTransport(b'{"parameters": {"n": 1}, "continues": true}\0'))
        replies = machine.more("org.example.Count", timeout=0.1)
        self.assertEqual(await anext(replies), {"n": 1})
        # Only waiting for a reply counts, not what the caller does in between.
        await asyncio.sleep(0.2)
        async with asyncio.timeout(10):
            with self.assertRaises(TimeoutError):
                await anext(replies)

    async def test_quote(self) -> None:
        # PID 1 refuses a unit description with control characters in it.
        self.assertEqual(
            [_quote(w) for w in ["echo", "a\nb", "c d", ""]], ["echo", '"a\\nb"', '"c d"', '""']
        )

    async def test_exit_status(self) -> None:
        def status(result: str, code: Any = None) -> int:
            return _exit_status({"Service": {"Result": result, "ExecMain": {"Status": code}}})

        self.assertEqual(status("success"), 0)
        self.assertEqual(status("exit_code", 3), 3)
        self.assertEqual(status("exit_code", 203), 203)
        self.assertEqual(status("signal", 9), 255)
        self.assertEqual(status("timeout"), 1)
        self.assertEqual(_exit_status({}), 1)

    async def test_command_error(self) -> None:
        self.assertIn("failing", str(_CommandError(4, ["false"], output="failing\n")))

    async def test_journal_text(self) -> None:
        entries: list[dict[str, Any]] = [{"MESSAGE": "one"}, {"MESSAGE": list(b"tw\xffo")}, {}]
        self.assertEqual(journal_text(entries), "one\ntw\ufffdo\n\n")


class TestTransports(AsyncTestCase, concurrent=True):
    async def test_annotations(self) -> None:
        # A method named varlink or sftp must not shadow the module in a lazy annotation.
        for cls in (Transport, SshTransport, VarlinkHttpTransport, Machine):
            for name in ("varlink", "sftp"):
                if hasattr(cls, name):
                    typing.get_type_hints(getattr(cls, name))

    async def test_ssh_command_lines(self) -> None:
        transport = SshTransport(["ssh", "-i", "key", "root@vsock/42"])
        self.assertEqual(
            transport._argv("-W", "/run/varlink/registry/io.systemd.Hostname"),
            ["ssh", "-i", "key", "-W", "/run/varlink/registry/io.systemd.Hostname", "root@vsock/42"],
        )

    async def test_varlink_http_state(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            transport = VarlinkHttpTransport("vsock+tls://42:1031/", ssh_key="/key", state_dir=tmp)
            self.assertEqual(transport.env, {"VARLINK_SSH_KEY": "/key", "XDG_CONFIG_HOME": tmp})
            # The helper only uses $XDG_CONFIG_HOME/varlinkctl-http when it exists.
            self.assertTrue((Path(tmp) / "varlinkctl-http").is_dir())
        transport = VarlinkHttpTransport("https://host:1031", ssh_key="/key")
        self.assertTrue((Path(transport.env["XDG_CONFIG_HOME"]) / "varlinkctl-http").is_dir())
