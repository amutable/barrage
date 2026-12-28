# SPDX-License-Identifier: MIT

"""
A running systemd instance that a test drives.

A :class:`Machine` reaches its guest through a :class:`Transport`, which
provides a varlink connection and SFTP session for interacting.
"""

import asyncio
import json
import os
import re
import secrets
import subprocess
import tempfile
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any, Protocol

from barrage import varlink
from barrage.sftp import Client, PathLike
from barrage.varlink import Connection

# How many entries to ask GetEntries for at once. It refuses requests that are too large.
_JOURNAL_BATCH = 10000


class Transport(Protocol):
    """A way into a guest."""

    def varlink(self, interface: str) -> AbstractAsyncContextManager[Connection]:
        """Connect to the guest service that implements ``interface``."""
        ...

    def sftp(self) -> AbstractAsyncContextManager[Client]:
        """Open an SFTP session on the guest's root file system."""
        ...


class SshTransport:
    """The guest's ssh server, as systemd's ``ssh-unix:`` varlink addresses use it."""

    def __init__(self, command: Sequence[str]) -> None:
        """``command`` is the ssh command line up to and including the destination,
        for example ``["ssh", "-i", key, "root@host"]``."""
        self.command = list(command)

    def _argv(self, *options: str) -> list[str]:
        return [*self.command[:-1], *options, self.command[-1]]

    def varlink(self, interface: str) -> AbstractAsyncContextManager[Connection]:
        return varlink.connect_command(self._argv("-W", f"/run/varlink/registry/{interface}"))

    @asynccontextmanager
    async def sftp(self) -> AsyncGenerator[Client]:
        async with varlink._spawn([*self._argv("-s"), "sftp"], None) as (reader, writer):
            yield await Client.open(reader, writer)


class VarlinkHttpTransport:
    """systemd's varlink-httpd, through the ``varlinkctl-http`` helper.

    The helper is found as ``varlinkctl`` finds it, in ``$SYSTEMD_VARLINK_BRIDGES_DIR`` or
    ``/usr/lib/systemd/varlink-bridges``, under the scheme of ``url``.
    """

    def __init__(self, url: str, *, ssh_key: PathLike, state_dir: PathLike | None = None) -> None:
        """``url`` is the bridge, for example ``vsock+tls://42:1031`` or ``https://host:1031``.
        ``ssh_key`` signs the requests. ``state_dir`` holds the pinned certificate, and is a
        temporary directory of this transport's own when not given."""
        self.url = url.rstrip("/")
        if state_dir is None:
            self._tmp = tempfile.TemporaryDirectory(prefix="varlink-http-")
            state_dir = self._tmp.name
        # The helper uses the first of $XDG_CONFIG_HOME/varlinkctl-http,
        # ~/.config/varlinkctl-http and /etc/varlinkctl-http that exists.
        (Path(state_dir) / "varlinkctl-http").mkdir(parents=True, exist_ok=True)
        self.env = {"VARLINK_SSH_KEY": os.fspath(ssh_key), "XDG_CONFIG_HOME": os.fspath(state_dir)}

    def varlink(self, interface: str) -> AbstractAsyncContextManager[Connection]:
        return varlink.connect(f"{self.url}/ws/services/{interface}", env=self.env)

    @asynccontextmanager
    async def sftp(self) -> AsyncGenerator[Client]:
        async with self.varlink("io.systemd.Sftp.Root") as conn:
            reader, writer = await conn.upgrade("io.systemd.Sftp.Root.Connect")
            yield await Client.open(reader, writer)


class _CommandError(subprocess.CalledProcessError):
    """A ``CalledProcessError`` that shows what the command printed."""

    def __str__(self) -> str:
        output = (self.output or "").rstrip()
        return f"{super().__str__()} Its output:\n{output}" if output else super().__str__()


def _quote(word: str) -> str:
    # PID 1 refuses a description with control characters in it.
    return word if re.fullmatch(r"[\w./:=@%+,-]+", word, re.ASCII) else json.dumps(word)


def _text(value: Any) -> str:
    # The journal hands out a field that is not valid UTF-8 as an array of bytes.
    if isinstance(value, list):
        return bytes(value).decode(errors="replace")
    return "" if value is None else str(value)


def journal_text(entries: Iterable[Mapping[str, Any]]) -> str:
    """The messages of journal entries, a line each, as ``journalctl -o cat`` prints them."""
    return "".join(_text(entry.get("MESSAGE")) + "\n" for entry in entries)


def _exit_status(runtime: Mapping[str, Any]) -> int:
    """The exit status of a finished transient service, as ``run0`` reports it."""
    service = runtime.get("Service") or {}
    result = service.get("Result")
    status = (service.get("ExecMain") or {}).get("Status")
    if result == "success":
        return 0
    if result == "exit_code":
        return status if isinstance(status, int) and 1 <= status <= 255 else 1
    if result == "signal":
        return 255
    return 1


class Machine:
    """A running systemd, reached through ``transport``. It does not start or stop anything.

    Give it a transport to drive a machine that already runs. A machine with a lifecycle
    subclasses it, starts the machine in ``__aenter__`` and sets ``transport`` once the
    machine can be reached.
    """

    def __init__(self, transport: Transport | None = None) -> None:
        self._transport = transport

    @property
    def transport(self) -> Transport:
        if self._transport is None:
            raise RuntimeError(f"{type(self).__name__} has no transport yet, it is not running")
        return self._transport

    @transport.setter
    def transport(self, transport: Transport) -> None:
        self._transport = transport

    async def call(
        self, method: str, parameters: Mapping[str, Any] | None = None, *, timeout: float | None = 30
    ) -> dict[str, Any]:
        """Call the varlink ``method`` of the guest service that implements its interface."""
        async with asyncio.timeout(timeout):
            async with self.transport.varlink(method.rpartition(".")[0]) as conn:
                return await conn.call(method, parameters)

    async def more(
        self, method: str, parameters: Mapping[str, Any] | None = None, *, timeout: float | None = 30
    ) -> AsyncIterator[dict[str, Any]]:
        """Call ``method`` with ``more`` and yield every reply.

        ``timeout`` is for each reply, not for all of them. Use ``None`` to follow something that
        can stay quiet for longer."""
        async with AsyncExitStack() as stack:
            async with asyncio.timeout(timeout):
                conn = await stack.enter_async_context(self.transport.varlink(method.rpartition(".")[0]))
            replies = conn.more(method, parameters)
            while True:
                # Only time the wait for a reply, not what the caller does with it.
                async with asyncio.timeout(timeout):
                    reply = await anext(replies, None)
                if reply is None:
                    return
                yield reply

    async def boot_id(self) -> str:
        boot_id: str = (await self.call("io.systemd.Hostname.Describe"))["BootID"]
        return boot_id

    async def wait_for_boot(self, *, timeout: float, previous_boot_id: str | None = None) -> str:
        """Wait until the service manager finished starting up a boot other than
        ``previous_boot_id``, and return its boot id."""
        waiting_for = "an answer"
        try:
            async with asyncio.timeout(timeout):
                while True:
                    # The guest is unreachable while it shuts down and boots.
                    try:
                        # Leave hostnamed alone until PID 1 is done starting up. It asks polkit about
                        # callers that are not root, such as varlink-httpd, and blocks while there is
                        # no dbus yet. If the boot is waiting for hostnamed too, that is a deadlock.
                        manager = await self.call("io.systemd.Manager.Describe")
                        if manager["runtime"].get("FinishTimestamp") is None:
                            waiting_for = "startup to finish"
                        elif (boot_id := await self.boot_id()) == previous_boot_id:
                            waiting_for = f"a boot other than {boot_id}"
                        else:
                            return boot_id
                    except (OSError, TimeoutError, varlink.VarlinkError) as e:
                        waiting_for = f"an answer, last error: {e}"
                    await asyncio.sleep(1)
        except TimeoutError:
            raise TimeoutError(f"No boot within {timeout}s, waiting for {waiting_for}") from None

    async def reboot(self, *, timeout: float = 120) -> None:
        """Reboot the guest and wait for the new boot."""
        boot_id = await self.boot_id()
        try:
            await self.call("io.systemd.Shutdown.Reboot")
        except ConnectionError:
            pass
        await self.wait_for_boot(timeout=timeout, previous_boot_id=boot_id)

    async def describe_unit(self, name: str) -> dict[str, Any]:
        """Return the unit's ``context`` and ``runtime``, as ``io.systemd.Unit.List`` gives them."""
        return await self.call("io.systemd.Unit.List", {"name": name})

    async def start_unit(self, name: str, *, wait: bool = False, timeout: float = 120) -> None:
        """``systemctl start`` the unit, or with ``wait`` ``systemctl start --wait``."""
        await self.run(["systemctl", "start", *(["--wait"] if wait else []), name], timeout=timeout)

    async def wait_for_unit(self, name: str, *, timeout: float = 120) -> None:
        """Wait for a unit that the boot starts to become active, and raise if it fails."""
        state = "unknown"
        try:
            async with asyncio.timeout(timeout):
                while True:
                    try:
                        state = (await self.describe_unit(name))["runtime"]["ActiveState"]
                    except varlink.VarlinkError as e:
                        if e.name != "io.systemd.Unit.NoSuchUnit":
                            raise
                        state = "not loaded"
                    if state == "active":
                        return
                    if state == "failed":
                        raise RuntimeError(f"{name} failed")
                    await asyncio.sleep(1)
        except TimeoutError:
            raise TimeoutError(f"{name} is not active after {timeout}s, it is {state}") from None

    async def _entries(self, parameters: Mapping[str, Any], attempts: int = 10) -> list[dict[str, Any]]:
        # The journal limits connections per user, so a refused connection is retried.
        for attempt in range(attempts):
            try:
                async with self.transport.varlink("io.systemd.JournalAccess") as conn:
                    try:
                        return [
                            reply["entry"]
                            async for reply in conn.more("io.systemd.JournalAccess.GetEntries", parameters)
                        ]
                    except varlink.VarlinkError as e:
                        if e.name in (
                            "io.systemd.JournalAccess.NoEntries",
                            "io.systemd.JournalAccess.NoMatches",
                        ):
                            return []
                        raise
            except ConnectionError:
                if attempt == attempts - 1:
                    raise
                await asyncio.sleep(0.1 * (attempt + 1))
        raise AssertionError("not reached")

    async def journal(self, *, units: Sequence[str] = (), limit: int | None = None) -> list[dict[str, Any]]:
        """Return the newest ``limit`` journal entries, of ``units`` only if given, oldest first.

        ``None`` is as many as the guest hands out in one call.
        """
        parameters: dict[str, Any] = {"limit": _JOURNAL_BATCH if limit is None else limit}
        if units:
            parameters["units"] = list(units)
        return await self._entries(parameters)

    async def _start_transient(self, unit: str, cmd: Sequence[str], exec_: Mapping[str, str]) -> int:
        words = [*(f"--{k.lower()}={_quote(v)}" for k, v in exec_.items()), *map(_quote, cmd)]
        context: dict[str, Any] = {
            "ID": unit,
            "Description": "barrage run: " + " ".join(words),
            # A failed command leaves no failed unit behind.
            "CollectMode": "inactive_or_failed",
            "Service": {"Type": "oneshot", "ExecStart": [{"path": cmd[0], "arguments": list(cmd)}]},
        }
        if exec_:
            context["Exec"] = dict(exec_)
        parameters = {"context": context, "notifyUnitChanges": True}
        async with self.transport.varlink("io.systemd.Unit") as conn:
            # Only the final reply, which comes when the start job is done, has the job.
            async for reply in conn.more("io.systemd.Unit.StartTransient", parameters):
                if reply.get("job") is not None:
                    return _exit_status(reply.get("runtime") or {})
        raise ConnectionError(f"The service manager did not say how {unit} ended")

    async def _run(self, unit: str, cmd: Sequence[str], exec_: Mapping[str, str]) -> tuple[int, str]:
        returncode = await self._start_transient(unit, cmd, exec_)
        # Once journald synchronized, it has everything the command printed.
        await self.call("io.systemd.Journal.Synchronize", timeout=None)
        entries = await self._entries({"units": [unit], "limit": _JOURNAL_BATCH})
        # GetEntries hands out only the newest entries, so a full batch may be missing the start.
        if len(entries) >= _JOURNAL_BATCH:
            raise RuntimeError(f"{unit} printed more than run() collects, write it to a file instead")
        return returncode, journal_text(e for e in entries if e.get("_SYSTEMD_UNIT") == unit)

    async def _stop(self, unit: str) -> None:
        stopper = f"barrage-stop-{secrets.token_hex(4)}.service"
        async with asyncio.timeout(30):
            await self._start_transient(stopper, ["systemctl", "stop", unit], {})

    async def run(
        self,
        cmd: Sequence[str],
        *,
        check: bool = True,
        user: str | None = None,
        group: str | None = None,
        timeout: float | None = 120,
    ) -> subprocess.CompletedProcess[str]:
        """Run ``cmd`` in the guest as a transient service, as ``systemd-run --wait`` does.

        ``stdout`` is what the service logged, with stdout and stderr as one stream, and
        ``stderr`` is ``None``. There is no stdin. A bare program name is looked up along
        the service manager's ``PATH``. A timeout or a cancellation stops the service.
        """
        unit = f"barrage-run-{secrets.token_hex(4)}.service"
        exec_ = {k: v for k, v in (("User", user), ("Group", group)) if v is not None}
        try:
            async with asyncio.timeout(timeout):
                returncode, output = await self._run(unit, cmd, exec_)
        except (TimeoutError, asyncio.CancelledError):
            # Shielded, so that a second cancellation does not leave the command running.
            try:
                await asyncio.shield(self._stop(unit))
            except Exception:
                pass
            raise
        if check and returncode != 0:
            raise _CommandError(returncode, list(cmd), output=output)
        return subprocess.CompletedProcess(list(cmd), returncode, stdout=output, stderr=None)

    def sftp(self) -> AbstractAsyncContextManager[Client]:
        """An SFTP session on the guest, for a test that handles many files."""
        return self.transport.sftp()

    async def read_bytes(self, path: PathLike) -> bytes:
        async with self.sftp() as client:
            return await client.read_bytes(path)

    async def read_text(self, path: PathLike) -> str:
        return (await self.read_bytes(path)).decode()

    async def write_bytes(self, path: PathLike, data: bytes, *, mode: int = 0o644) -> None:
        async with self.sftp() as client:
            await client.write_bytes(path, data, mode=mode)

    async def write_text(self, path: PathLike, text: str, *, mode: int = 0o644) -> None:
        await self.write_bytes(path, text.encode(), mode=mode)

    async def mkdir(self, path: PathLike, *, mode: int = 0o755, parents: bool = False) -> None:
        async with self.sftp() as client:
            await client.mkdir(path, mode=mode, parents=parents)

    async def exists(self, path: PathLike) -> bool:
        async with self.sftp() as client:
            return await client.exists(path)

    async def listdir(self, path: PathLike) -> list[str]:
        async with self.sftp() as client:
            return await client.listdir(path)

    async def unlink(self, path: PathLike) -> None:
        async with self.sftp() as client:
            await client.unlink(path)

    async def rmdir(self, path: PathLike) -> None:
        async with self.sftp() as client:
            await client.rmdir(path)

    async def rename(self, source: PathLike, target: PathLike) -> None:
        """Rename ``source`` to ``target``, replacing ``target``."""
        async with self.sftp() as client:
            await client.rename(source, target)
