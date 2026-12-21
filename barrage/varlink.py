# SPDX-License-Identifier: MIT

"""
A varlink client on asyncio.

:func:`connect` accepts the same addresses ``varlinkctl`` takes::

    async with varlink.connect("unix:/run/systemd/io.systemd.Manager") as conn:
        reply = await conn.call("io.systemd.Manager.Describe")

A connection takes one call at a time, so open one per call where calls
should run concurrently.
"""

import asyncio
import contextlib
import json
import os
import re
import shlex
import socket
import tempfile
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

from barrage.subprocess import spawn

# Where systemd keeps its bridge helpers binaries. There's one per address scheme (like "https")
BRIDGES_DIR = "/usr/lib/systemd/varlink-bridges"

# Journal entries in one reply can be larger than asyncio's default of 64 KiB.
_LIMIT = 16 << 20

# How long a helper gets to exit by itself once its connection is closed.
_EXIT_TIMEOUT = 5


class VarlinkError(Exception):
    """An error reply, with the error's ``name`` and ``parameters``."""

    def __init__(self, name: str, parameters: dict[str, Any]) -> None:
        super().__init__(f"{name}: {json.dumps(parameters)}" if parameters else name)
        self.name = name
        self.parameters = parameters


class Connection:
    """A varlink connection. Get one from :func:`connect` or :func:`connect_command`."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer

    async def _send(self, method: str, parameters: Mapping[str, Any] | None, **flags: bool) -> None:
        message: dict[str, Any] = {"method": method, "parameters": dict(parameters or {})}
        message |= {k: True for k, v in flags.items() if v}
        self._writer.write(json.dumps(message).encode() + b"\0")
        await self._writer.drain()

    async def _receive(self) -> dict[str, Any]:
        try:
            data = await self._reader.readuntil(b"\0")
        except asyncio.IncompleteReadError as e:
            raise ConnectionError("varlink connection closed") from e
        reply: dict[str, Any] = json.loads(data[:-1])
        if "error" in reply:
            raise VarlinkError(reply["error"], reply.get("parameters") or {})
        return reply

    async def call(self, method: str, parameters: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Call ``method`` and return the parameters of its reply."""
        await self._send(method, parameters)
        return (await self._receive()).get("parameters") or {}

    async def more(
        self, method: str, parameters: Mapping[str, Any] | None = None
    ) -> AsyncIterator[dict[str, Any]]:
        """Call ``method`` with ``more`` and yield the parameters of every reply."""
        await self._send(method, parameters, more=True)
        while True:
            reply = await self._receive()
            yield reply.get("parameters") or {}
            if not reply.get("continues"):
                return

    async def upgrade(
        self, method: str, parameters: Mapping[str, Any] | None = None
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Call ``method`` with ``upgrade`` and return the raw stream that follows the reply.

        The connection must not be used for varlink afterwards.
        """
        await self._send(method, parameters, upgrade=True)
        await self._receive()

        # We have chewed through all the varlink json, but the "upgraded" protocol
        # could have some data in the reader so return that instead of a socket.
        return self._reader, self._writer


# How sd_varlink_connect_exec(3) hands a program its connection, as fd 3 by the sd_listen_fds(3)
# protocol. The shell moves the socket there from stdin, and exec keeps the pid in LISTEN_PID.
_CONNECT_EXEC = (
    'export LISTEN_PID=$$ LISTEN_FDS=1 LISTEN_FDNAMES=varlink; exec "$0" "$@" 3<&0 </dev/null >/dev/null'
)


def _connect_exec(argv: Sequence[str]) -> list[str]:
    """``argv`` wrapped so that it gets its connection as ``sd_varlink_connect_exec()`` gives it."""
    return ["/bin/sh", "-c", _CONNECT_EXEC, *argv]


@asynccontextmanager
async def _spawn(
    argv: Sequence[str], env: Mapping[str, str] | None
) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    """Run ``argv`` with one end of a socket pair as its stdin and stdout, and yield a stream on
    the other end.

    A lost connection raises ``ConnectionError`` with what the command wrote to stderr.
    """
    # We keep one end and the command gets the other. Its stderr goes to a file, which unlike a
    # pipe needs nobody to read it while the command runs.
    ours, theirs = socket.socketpair()
    with ours, theirs, tempfile.TemporaryFile() as errors:
        async with spawn(
            argv,
            stdin=theirs.fileno(),
            stdout=theirs.fileno(),
            stderr=errors,
            env={**os.environ, **(env or {})},
            check=False,
        ) as proc:
            theirs.close()
            reader, writer = await asyncio.open_unix_connection(sock=ours, limit=_LIMIT)
            try:
                yield reader, writer
            except (ConnectionError, asyncio.IncompleteReadError) as e:
                # The connection broke, close our end so the command exits and finishes out its stderr.
                writer.close()
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(_EXIT_TIMEOUT):
                        await proc.wait()
                errors.seek(0)
                text = errors.read().decode(errors="replace").strip()
                message = f"{shlex.join(argv)}: {e}"
                raise ConnectionError(f"{message}\n{text}" if text else message) from e
            finally:
                # spawn() waits for the command to finish, but we wanna use it for commands
                # that don't wrap themselves up, so let's try and clean up as much as possible here.
                writer.close()
                with contextlib.suppress(ProcessLookupError):
                    proc.terminate()


@asynccontextmanager
async def connect_command(
    argv: Sequence[str], *, env: Mapping[str, str] | None = None
) -> AsyncGenerator[Connection]:
    """Run ``argv`` and use its stdin and stdout as the connection.

    ``env`` is laid over the environment. When the connection is lost, the
    ``ConnectionError`` carries what the command wrote to stderr.
    """
    async with _spawn(argv, env) as (reader, writer):
        yield Connection(reader, writer)


def _bridge(scheme: str, env: Mapping[str, str]) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9+.-]*", scheme):
        raise ValueError(f"Not a varlink address: {scheme!r}")
    directory = env.get("SYSTEMD_VARLINK_BRIDGES_DIR") or BRIDGES_DIR
    path = os.path.join(directory, scheme)
    if not os.access(path, os.X_OK):
        raise ValueError(f"No varlink bridge helper for {scheme}: in {directory}")
    return path


@asynccontextmanager
async def connect(address: str, *, env: Mapping[str, str] | None = None) -> AsyncGenerator[Connection]:
    """Connect to ``address``, interpreted the way ``varlinkctl`` does.

    A unix socket is connected to directly. Any other address is reached through a program that
    relays it mimicking sd-varlink:

    - ``unix:/path``, or a bare ``/path``, is the socket itself
    - ``exec:/path`` runs a program that serves the connection on fd 3
    - ``ssh-unix:HOST:/path`` runs ``ssh -W`` to a socket on another host
    - ``ssh-exec:HOST:CMD`` runs a program on another host through ssh
    - ``SCHEME:...`` runs the helper named ``SCHEME`` in ``$SYSTEMD_VARLINK_BRIDGES_DIR`` or
      ``/usr/lib/systemd/varlink-bridges``, such as ``https://...`` for the HTTP bridge

    ``env`` is laid over the environment, both for finding programs and for running them.
    """
    scheme, _, rest = address.partition(":")
    if address.startswith("/") or scheme == "unix":
        path = address if address.startswith("/") else rest
        reader, writer = await asyncio.open_unix_connection(path, limit=_LIMIT)
        try:
            yield Connection(reader, writer)
        finally:
            writer.close()
    else:
        command = _command(address, {**os.environ, **(env or {})})
        async with _spawn(command, env) as (reader, writer):
            yield Connection(reader, writer)


def _command(address: str, env: Mapping[str, str]) -> list[str]:
    """The program that reaches ``address`` and relays it over its stdin and stdout."""
    scheme, _, rest = address.partition(":")
    ssh = env.get("SYSTEMD_SSH") or "ssh"
    match scheme:
        case "ssh" | "ssh-unix":
            host, path = _split_host(address, rest)
            return [ssh, "-W", path, host]
        case "ssh-exec":
            host, cmd = _split_host(address, rest)
            return [ssh, "-e", "none", "-T", host, "env", "SYSTEMD_VARLINK_LISTEN=-", *shlex.split(cmd)]
        case "exec":
            return _connect_exec([rest])
        case _:
            return _connect_exec([_bridge(scheme, env), address])


def _split_host(address: str, rest: str) -> tuple[str, str]:
    """Split ``HOST:what`` into the host and what follows it."""
    host, sep, what = rest.partition(":")
    if not sep:
        raise ValueError(f"No ':' between host and path in {address!r}")
    return host, what
