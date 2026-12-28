# SPDX-License-Identifier: MIT

"""
Virtual machines started with ``systemd-vmspawn``.

A :class:`VM` is a :class:`barrage.systemd.Machine` that barrage boots itself,
and is meant to be monitored for the lifetime of a test class::

    class BootTests(MonitoredTestCase):
        @classmethod
        async def setUpClass(cls) -> None:
            await super().setUpClass()
            cls.vm, _ = await cls.monitor_async_context(VM("build/image.raw"))

        async def test_is_running(self) -> None:
            result = await self.vm.run(["systemctl", "is-system-running"])
            self.assertEqual(result.stdout, "running\\n")

How the guest is reached is up to the ``transport`` argument, a function that
takes the VM and returns a :class:`barrage.systemd.Transport`.
"""

import asyncio
import contextlib
import datetime
import glob
import os
import random
import shlex
import socket
import string
import sys
import tempfile
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from pathlib import Path
from typing import Self

from barrage.sftp import PathLike
from barrage.subprocess import DEVNULL, PIPE, STDOUT, run, spawn
from barrage.systemd import Machine, SshTransport, Transport, VarlinkHttpTransport
from barrage.taskgroups import TaskGroup


class UnexpectedExitError(Exception):
    """The VM unexpectedly exited."""


def ssh_transport(vm: "VM") -> SshTransport:
    """Reach the guest's ssh server on vsock with the key vmspawn generated.

    This is how systemd expects a VM to be reached.
    """
    return SshTransport(vm.ssh_command())


def varlink_http_transport(vm: "VM", *, port: int = 1031) -> VarlinkHttpTransport:
    """Reach varlink-httpd on vsock, signing with the key vmspawn generated.

    It needs an image that ships varlink-httpd and enables systemd's varlink sftp units.
    """
    assert vm._tmpdir is not None, f"{vm.name} is not running"
    return VarlinkHttpTransport(f"vsock+tls://{vm.cid}:{port}", ssh_key=vm.ssh_key, state_dir=vm._tmpdir)


class VM(Machine):
    """A guest booted with ``systemd-vmspawn`` while the context is entered.

    ``__aenter__`` returns once the guest reported ``READY=1``. ``__aexit__`` returns once the VM
    is gone, after :meth:`terminate` or :meth:`wait`. An unexpected exit raises
    :class:`UnexpectedExitError`. A guest that does not shut down within ``stop_timeout`` seconds
    is killed.

    ``expect_exit=True`` is for a guest that ends by itself. ``__aenter__`` then returns once
    vmspawn runs, no exit is unexpected, and :meth:`wait` returns the status.

    The image boots as an ephemeral copy unless ``ephemeral=False``. ``ram``, ``tpm`` and
    ``secure_boot`` are left to vmspawn when ``None``. ``credentials`` are system credentials
    for the guest, ``cmdline`` is the kernel command line, and ``qemu_args`` are passed to qemu.
    The console and the forwarded journal are kept under ``logdir`` when given, and in a
    temporary directory otherwise.
    """

    def __init__(
        self,
        image: PathLike | None = None,
        *,
        transport: Callable[["VM"], Transport] = ssh_transport,
        vmspawn_args: Sequence[str] = (),
        credentials: Mapping[str, str] | None = None,
        cmdline: Sequence[str] = (),
        qemu_args: Sequence[str] = (),
        ram: str | None = None,
        tpm: bool | None = None,
        secure_boot: bool | None = None,
        ephemeral: bool = True,
        expect_exit: bool = False,
        boot_timeout: float = 600,
        # Longer than the 90s that systemd in the guest gives a service to stop.
        stop_timeout: float = 120,
        logdir: PathLike | None = None,
        label: str | None = None,
    ) -> None:
        super().__init__()
        now = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        suffix = "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
        self.name = f"barrage-{now}-{suffix}"
        self.cid = random.randint(3, 0xFFFFFFFE)
        self.label = label
        self.credentials = dict(credentials or {})
        self._make_transport = transport
        self._image = image
        self._vmspawn_args = list(vmspawn_args)
        self._cmdline = list(cmdline)
        self._qemu_args = list(qemu_args)
        self._ram = ram
        self._tpm = tpm
        self._secure_boot = secure_boot
        self._ephemeral = ephemeral
        self._expect_exit = expect_exit
        self._boot_timeout = boot_timeout
        self._stop_timeout = stop_timeout
        self._logdir = logdir
        self._vmspawn: asyncio.subprocess.Process | None = None
        self._kill_timer: asyncio.TimerHandle | None = None
        self._tmpdir: str | None = None
        self._ssh_master: asyncio.Task[object] | None = None
        self._share_ssh = False
        self._ready = asyncio.Event()
        self._tg: TaskGroup | None = None
        self._exit_expected = expect_exit
        self._cleanup = contextlib.AsyncExitStack()

    @property
    def transport(self) -> Transport:
        # Made on first use, because what it needs (such as the key)
        # exists only once vmspawn runs.
        if self._transport is None and self._vmspawn is not None:
            self._transport = self._make_transport(self)
        return super().transport

    @transport.setter
    def transport(self, transport: Transport) -> None:
        self._transport = transport

    @property
    def ssh_key(self) -> Path:
        """The private key vmspawn generated, in its runtime directory, while the VM runs."""
        runtime = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
        patterns = [
            f"/run/systemd/vmspawn/{self.name}/ed25519",
            f"{runtime}/systemd/vmspawn/{self.name}/ed25519",
            f"{runtime}/systemd/vmspawn/{self.name}/{self.name}-ed25519",
            f"{runtime}/systemd/vmspawn.*/{self.name}-ed25519",
            f"{runtime}/systemd/vmspawn/{self.name}-ed25519",
        ]
        if directory := os.environ.get("RUNTIME_DIRECTORY"):
            patterns += [f"{directory}/{self.name}/ed25519", f"{directory}/{self.name}-ed25519"]
        for pattern in patterns:
            if matches := glob.glob(pattern):
                return Path(matches[0])
        raise FileNotFoundError(f"No ssh key of {self.name} from vmspawn in any of {patterns}")

    def ssh_command(self, user: str = "root") -> list[str]:
        """The ssh command line up to and including the destination, the guest's ssh server
        on vsock as ``user``. Commands as root share one connection while the VM runs
        to avoid rate limits during parallel test cases."""
        command = self._ssh(user, "-o", "ControlMaster=no")
        if user == "root" and not self._share_ssh:
            self._share_ssh = True
            if self._ready.is_set():
                self._start_ssh_master()
        return command

    def _start_ssh_master(self) -> None:
        # The connection ssh_command() shares. A reboot ends it, so each boot starts a new one.
        if self._tg is not None and (self._ssh_master is None or self._ssh_master.done()):
            master = self._ssh("root", "-o", "ControlMaster=yes", "-N")
            run_ = run(master, stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL, check=False)
            self._ssh_master = self._tg.create_task(run_, name=f"ssh-{self.name}")

    def _ssh(self, user: str, *options: str) -> list[str]:
        key = self.ssh_key
        assert self._tmpdir is not None, f"{self.name} is not running"
        return [
            "ssh",
            "-F", "/usr/lib/systemd/ssh_config.d/20-systemd-ssh-proxy.conf",
            "-i", str(key),
            "-o", "IdentitiesOnly=yes",
            "-o", "LogLevel=ERROR",
            "-o", f"ControlPath={self._tmpdir}/%C",
            *options,
            f"{user}@vsock/{self.cid}",
        ]  # fmt: skip

    def _argv(self) -> list[str]:
        argv = ["systemd-vmspawn", *self._vmspawn_args]
        if self._image is not None:
            argv.append(f"--image={os.fspath(self._image)}")
        if self._ephemeral:
            argv.append("--ephemeral")
        argv += [
            f"--machine={self.name}",
            "--register=no",
            # Fails at once instead of waiting for a boot that cannot report back.
            "--vsock=yes",
            f"--vsock-cid={self.cid}",
            f"--forward-journal={self.journal_path}",
            "--console=read-only",
        ]
        if self._ram is not None:
            argv.append(f"--ram={self._ram}")
        if self._tpm is not None:
            argv.append(f"--tpm={'yes' if self._tpm else 'no'}")
        if self._secure_boot is not None:
            argv.append(f"--secure-boot={'yes' if self._secure_boot else 'no'}")
        for name, value in self.credentials.items():
            # vmspawn C-unescapes the value.
            argv.append(f"--set-credential={name}:{value.replace('\\', '\\\\')}")
        return argv + self._cmdline

    @contextlib.asynccontextmanager
    async def _spawn(self, env: dict[str, str]) -> AsyncGenerator[asyncio.subprocess.Process]:
        argv = self._argv()
        command = shlex.join(argv)
        if extra := env.get("SYSTEMD_VMSPAWN_QEMU_EXTRA"):
            command = f"SYSTEMD_VMSPAWN_QEMU_EXTRA={shlex.quote(extra)} {command}"
        print(f"[{self.name}] {command}")
        try:
            async with spawn(argv, env=env, stdout=PIPE, stderr=STDOUT, check=False) as vmspawn:
                self._vmspawn = vmspawn
                try:
                    yield vmspawn
                    await vmspawn.wait()
                except BaseException:
                    # spawn() terminates vmspawn, and then waits for as long as it takes.
                    self._kill_later()
                    raise
        finally:
            if self._kill_timer is not None:
                self._kill_timer.cancel()

    def _kill_later(self) -> None:
        def kill() -> None:
            if self._vmspawn is not None and self._vmspawn.returncode is None:
                print(f"[{self.name}] did not stop within {self._stop_timeout}s, killing it")
                self._vmspawn.kill()

        if self._kill_timer is None:
            self._kill_timer = asyncio.get_running_loop().call_later(self._stop_timeout, kill)

    async def __aenter__(self) -> Self:
        async with contextlib.AsyncExitStack() as stack:
            # Logs go into logdir or a temporary dir
            if self._logdir is not None:
                logdir = Path(self._logdir) / self.name
                logdir.mkdir(parents=True, exist_ok=True)
            else:
                logdir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix=f"{self.name}-")))
            self.journal_path = logdir / "vm.journal"
            self.console_path = logdir / "vm.console"
            print(f"Starting {self.name} for {self.label or 'a test'}, logs in {logdir}")

            # Where the transports keep their state. ssh puts its control socket here, so the
            # path is intentionally short to stay under the 108 byte unix socket path limit.
            self._tmpdir = stack.enter_context(tempfile.TemporaryDirectory(prefix="barrage-vm-"))

            # Setup a notify socket for vmspawn to use to tell us the VM is up
            notify = stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM))
            notify_path = os.path.join(stack.enter_context(tempfile.TemporaryDirectory()), "notify")
            notify.bind(notify_path)
            notify.setblocking(False)

            # Let vmspawn inherit our env plus the socket path
            env = {**os.environ, "NOTIFY_SOCKET": notify_path}

            # Keeps the guest's console from asking the terminal for its size.
            env["TERM"] = "dumb"

            # vmspawn appends $SYSTEMD_VMSPAWN_QEMU_EXTRA to qemu's command line,
            # so add ours to whatever the caller's environment already has there.
            if self._qemu_args:
                extra = [env.get("SYSTEMD_VMSPAWN_QEMU_EXTRA", ""), shlex.join(self._qemu_args)]
                env["SYSTEMD_VMSPAWN_QEMU_EXTRA"] = " ".join(filter(None, extra))

            console = stack.enter_context(self.console_path.open("wb"))
            tg = self._tg = await stack.enter_async_context(TaskGroup())
            vmspawn, _ = await tg.monitor_async_context(self._spawn(env), name=f"vmspawn-{self.name}")
            ready = self._ready

            # Plumb the console output to both a file and stdout so
            # test failures show it.
            async def relay_console() -> None:
                assert vmspawn.stdout is not None
                while data := await vmspawn.stdout.read(4096):
                    console.write(data)
                    console.flush()
                    sys.stdout.write(data.decode(errors="replace"))
                    sys.stdout.flush()

            # Listen for ready notifications from the guest, which happens
            # on _any_ boot (even a reboot).
            async def listen() -> None:
                loop = asyncio.get_running_loop()
                while True:
                    message = await loop.sock_recv(notify, 4096)
                    if "READY=1" in message.decode(errors="replace").splitlines():
                        ready.set()
                        if self._share_ssh:
                            self._start_ssh_master()

            # Wait for vmspawn to exit and clean up other tasks.
            async def supervise() -> None:
                status = await vmspawn.wait()
                if not self._exit_expected:
                    when = "" if ready.is_set() else " before it was ready"
                    raise UnexpectedExitError(f"VM {self.name} exited with status {status}{when}")
                listener.cancel()
                if self._ssh_master is not None:
                    self._ssh_master.cancel()

            tg.create_task(relay_console(), name=f"vmspawn-console-{self.name}")
            listener = tg.create_task(listen(), name=f"vmspawn-notify-{self.name}")
            tg.create_task(supervise(), name=f"vmspawn-supervise-{self.name}")

            if not self._expect_exit:
                try:
                    await asyncio.wait_for(ready.wait(), self._boot_timeout)
                except TimeoutError:
                    await self.dump_debug()
                    raise TimeoutError(
                        f"VM {self.name} was not ready within {self._boot_timeout}s"
                    ) from None

            # Things booted successfully, clean the clean up stack for __aexit__ usage.
            self._cleanup = stack.pop_all()
            return self

    async def __aexit__(self, *exc: object) -> None:
        # Nobody is left to stop the VM when the block raised.
        if exc[0] is not None:
            self.terminate()
        await self._cleanup.aclose()

    def terminate(self) -> None:
        """Ask the VM to stop. ``__aexit__`` returns once it does, or was killed for taking too long."""
        self._exit_expected = True
        if self._vmspawn is not None and self._vmspawn.returncode is None:
            self._vmspawn.terminate()
            self._kill_later()

    async def wait(self, *, timeout: float | None = None) -> int:
        """Wait for a guest that ends by itself, and return its exit status as vmspawn reports it."""
        assert self._vmspawn is not None, f"{self.name} is not running"
        self._exit_expected = True
        try:
            async with asyncio.timeout(timeout):
                return await self._vmspawn.wait()
        except TimeoutError:
            self._exit_expected = self._expect_exit
            raise

    async def dump_debug(self, lines: int = 100) -> None:
        """Print the end of the console and of the journal the guest forwarded."""
        if self._vmspawn is not None and self._vmspawn.returncode is not None:
            print(f"[{self.name}] vmspawn exited with status {self._vmspawn.returncode}")
        if self.console_path.exists():
            console = self.console_path.read_text(errors="replace").splitlines()
            print(f"[{self.name}] === console (last {lines} lines) ===")
            print("\n".join(console[-lines:]))
        if self.journal_path.exists():
            print(f"[{self.name}] === journal (last {lines} entries) ===")
            journalctl = ["journalctl", f"--file={self.journal_path}", "--no-pager", "-n", str(lines)]
            try:
                async with asyncio.timeout(30):
                    await run(journalctl, check=False)
            except (OSError, TimeoutError) as e:
                print(f"[{self.name}] journalctl failed: {e}")
