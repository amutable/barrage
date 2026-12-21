# SPDX-License-Identifier: MIT

"""Tests for :mod:`barrage.varlink`, against a varlink server in this process."""

import asyncio
import json
import os
import stat
import sys
import tempfile
import textwrap
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from barrage import AsyncTestCase, varlink


async def _serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    def send(message: dict[str, Any]) -> None:
        writer.write(json.dumps(message).encode() + b"\0")

    try:
        while data := await reader.readuntil(b"\0"):
            call = json.loads(data[:-1])
            method, parameters = call["method"], call.get("parameters", {})
            if method == "org.example.Echo":
                send({"parameters": parameters})
            elif method == "org.example.Count":
                assert call.get("more")
                for i in range(parameters["n"]):
                    send({"parameters": {"i": i}, "continues": i < parameters["n"] - 1})
            elif method == "org.example.Upgrade":
                assert call.get("upgrade")
                send({})
                writer.write(b"raw:")
                writer.write(await reader.readexactly(5))
            else:
                send({"error": "org.varlink.service.MethodNotFound", "parameters": {"method": method}})
            await writer.drain()
    except asyncio.IncompleteReadError:
        pass
    finally:
        writer.close()


@asynccontextmanager
async def _server() -> AsyncGenerator[str]:
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "socket")
        server = await asyncio.start_unix_server(_serve, path)
        async with server:
            yield path


def _script(directory: str, name: str, body: str) -> str:
    path = os.path.join(directory, name)
    Path(path).write_text(f"#!{sys.executable}\n" + textwrap.dedent(body))
    os.chmod(path, stat.S_IRWXU)
    return path


# Connects fd 3 or stdin/stdout to the socket named by $SERVER, after checking the
# sd_listen_fds() contract and recording its arguments and environment in $RECORD.
_HELPER = """\
import json, os, socket, sys, threading
fds = os.environ.get("LISTEN_FDS")
if fds:
    assert fds == "1" and os.environ["LISTEN_PID"] == str(os.getpid()), os.environ
    assert os.environ["LISTEN_FDNAMES"] == "varlink"
    ours = socket.socket(fileno=3)
    src, dst = ours.fileno(), ours.fileno()
else:
    src, dst = 0, 1
if record := os.environ.get("RECORD"):
    with open(record, "w") as f:
        json.dump({"argv": sys.argv[1:], "X": os.environ.get("X"), "HOME": os.environ.get("HOME")}, f)
if os.environ.get("FAIL"):
    sys.exit("helper: cannot reach the server")
server = socket.socket(socket.AF_UNIX)
server.connect(os.environ["SERVER"])

def up():
    while data := os.read(src, 65536):
        server.sendall(data)
    server.shutdown(socket.SHUT_WR)

threading.Thread(target=up, daemon=True).start()
while data := server.recv(65536):
    os.write(dst, data)
"""


class TestConnection(AsyncTestCase, concurrent=True):
    async def test_call(self) -> None:
        async with _server() as path:
            async with varlink.connect(f"unix:{path}") as conn:
                self.assertEqual(await conn.call("org.example.Echo", {"a": 1}), {"a": 1})
                self.assertEqual(await conn.call("org.example.Echo"), {})

    async def test_bare_path(self) -> None:
        async with _server() as path:
            async with varlink.connect(path) as conn:
                self.assertEqual(await conn.call("org.example.Echo", {"a": 1}), {"a": 1})

    async def test_more(self) -> None:
        async with _server() as path:
            async with varlink.connect(path) as conn:
                replies = [r async for r in conn.more("org.example.Count", {"n": 3})]
        self.assertEqual(replies, [{"i": 0}, {"i": 1}, {"i": 2}])

    async def test_error(self) -> None:
        async with _server() as path:
            async with varlink.connect(path) as conn:
                with self.assertRaises(varlink.VarlinkError) as cm:
                    await conn.call("org.example.Nope")
        e = cm.exception
        assert isinstance(e, varlink.VarlinkError)
        self.assertEqual(e.name, "org.varlink.service.MethodNotFound")
        self.assertEqual(e.parameters, {"method": "org.example.Nope"})

    async def test_upgrade(self) -> None:
        async with _server() as path:
            async with varlink.connect(path) as conn:
                reader, writer = await conn.upgrade("org.example.Upgrade")
                writer.write(b"hello")
                self.assertEqual(await reader.readexactly(9), b"raw:hello")

    async def test_closed(self) -> None:
        async with _server() as path:
            async with varlink.connect(path) as conn:
                writer = conn._writer
                writer.write_eof()
                with self.assertRaises(ConnectionError):
                    await conn._receive()


class TestHelpers(AsyncTestCase, concurrent=True):
    async def test_exec(self) -> None:
        async with _server() as path:
            with tempfile.TemporaryDirectory() as tmp:
                helper = _script(tmp, "helper", _HELPER)
                record = os.path.join(tmp, "record")
                env = {"SERVER": path, "RECORD": record, "X": "y"}
                async with varlink.connect(f"exec:{helper}", env=env) as conn:
                    self.assertEqual(await conn.call("org.example.Echo", {"a": 1}), {"a": 1})
                recorded = json.loads(Path(record).read_text())
        self.assertEqual(recorded["argv"], [])
        # env is laid over the environment, not put in its place
        self.assertEqual(recorded["X"], "y")
        self.assertEqual(recorded["HOME"], os.environ.get("HOME"))

    async def test_bridge(self) -> None:
        async with _server() as path:
            with tempfile.TemporaryDirectory() as tmp:
                _script(tmp, "fake+tls", _HELPER)
                record = os.path.join(tmp, "record")
                env = {"SERVER": path, "RECORD": record, "SYSTEMD_VARLINK_BRIDGES_DIR": tmp}
                url = "fake+tls://42:1031/ws/services/org.example"
                async with varlink.connect(url, env=env) as conn:
                    replies = [r async for r in conn.more("org.example.Count", {"n": 2})]
                recorded = json.loads(Path(record).read_text())
        self.assertEqual(replies, [{"i": 0}, {"i": 1}])
        self.assertEqual(recorded["argv"], [url])

    async def test_no_bridge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = {"SYSTEMD_VARLINK_BRIDGES_DIR": tmp}
            with self.assertRaises(ValueError):
                async with varlink.connect("nope://x", env=env):
                    pass

    async def test_helper_stderr(self) -> None:
        async with _server() as path:
            with tempfile.TemporaryDirectory() as tmp:
                helper = _script(tmp, "helper", _HELPER)
                env = {"SERVER": path, "FAIL": "1"}
                with self.assertRaises(ConnectionError) as cm:
                    async with varlink.connect(f"exec:{helper}", env=env) as conn:
                        await conn.call("org.example.Echo")
        self.assertIn("helper: cannot reach the server", str(cm.exception))

    async def test_connect_command(self) -> None:
        async with _server() as path:
            with tempfile.TemporaryDirectory() as tmp:
                helper = _script(tmp, "helper", _HELPER)
                async with varlink.connect_command([helper], env={"SERVER": path}) as conn:
                    self.assertEqual(await conn.call("org.example.Echo", {"b": 2}), {"b": 2})

    async def test_command_that_stays(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # Like ssh -W to a server that does not hang up on EOF.
            helper = _script(tmp, "helper", "import time\ntime.sleep(60)\n")
            async with asyncio.timeout(2):
                async with varlink.connect_command([helper]):
                    pass

    async def _ssh(self, address: str) -> tuple[list[str], dict[str, Any]]:
        async with _server() as path:
            with tempfile.TemporaryDirectory() as tmp:
                ssh = _script(tmp, "ssh", _HELPER)
                record = os.path.join(tmp, "record")
                env = {"SERVER": path, "RECORD": record, "SYSTEMD_SSH": ssh}
                async with varlink.connect(address, env=env) as conn:
                    reply = await conn.call("org.example.Echo", {"c": 3})
                return json.loads(Path(record).read_text())["argv"], reply

    async def test_ssh_unix(self) -> None:
        argv, reply = await self._ssh("ssh-unix:root@host:/run/varlink/registry/org.example")
        self.assertEqual(argv, ["-W", "/run/varlink/registry/org.example", "root@host"])
        self.assertEqual(reply, {"c": 3})

    async def test_ssh_exec(self) -> None:
        argv, _ = await self._ssh("ssh-exec:host:/usr/lib/example --flag 'a b'")
        remote = ["env", "SYSTEMD_VARLINK_LISTEN=-", "/usr/lib/example", "--flag", "a b"]
        self.assertEqual(argv, ["-e", "none", "-T", "host", *remote])
