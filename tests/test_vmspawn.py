# SPDX-License-Identifier: MIT

"""Tests for :mod:`barrage.vmspawn`, against a fake ``systemd-vmspawn``."""

import asyncio
import json
import os
import stat
import sys
import tempfile
from pathlib import Path
from typing import Any

from barrage import AsyncTestCase, TaskGroup
from barrage.systemd import SshTransport, VarlinkHttpTransport
from barrage.vmspawn import VM, UnexpectedExitError, varlink_http_transport

# Records how it was started, prints a console line, reports READY=1 like vmspawn does for a
# guest, and then exits or runs until it is killed, as its FAKE_* variables say.
_VMSPAWN = """\
import json, os, signal, socket, sys, time
if "FAKE_STUCK" in os.environ:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if record := os.environ.get("FAKE_RECORD"):
    with open(record, "w") as f:
        env = {k: os.environ.get(k) for k in ("TERM", "SYSTEMD_VMSPAWN_QEMU_EXTRA")}
        json.dump({"argv": sys.argv[1:], "env": env}, f)
print("console says hello", flush=True)
time.sleep(float(os.environ.get("FAKE_BOOT", "0")))
if os.environ.get("FAKE_READY", "1") == "1":
    s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    s.sendto(b"STATUS=VM running\\nREADY=1\\n", os.environ["NOTIFY_SOCKET"])
if "FAKE_EXIT" in os.environ:
    time.sleep(float(os.environ.get("FAKE_RUN", "0")))
    sys.exit(int(os.environ["FAKE_EXIT"]))
time.sleep(1000)
"""


def _leaf(e: BaseException) -> BaseException:
    while isinstance(e, BaseExceptionGroup):
        e = e.exceptions[0]
    return e


class TestVM(AsyncTestCase, concurrent=True):
    tmp: Path

    async def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        vmspawn = self.tmp / "systemd-vmspawn"
        vmspawn.write_text(f"#!{sys.executable}\n" + _VMSPAWN)
        vmspawn.chmod(stat.S_IRWXU)
        # The environment is the test's own, so this finds the fake for this test only.
        os.environ["PATH"] = f"{self.tmp}:{os.environ['PATH']}"
        os.environ["FAKE_RECORD"] = str(self.tmp / "record")

    async def tearDown(self) -> None:
        self._tmp.cleanup()

    def recorded(self) -> dict[str, Any]:
        result: dict[str, Any] = json.loads((self.tmp / "record").read_text())
        return result

    async def test_start_and_terminate(self) -> None:
        vm = VM(
            "image.raw",
            credentials={"a": "1", "b": "3", "c": "back\\slash"},
            cmdline=["quiet"],
            qemu_args=["-device", "virtio-rng-pci"],
            ram="1G",
            tpm=False,
            logdir=self.tmp / "logs",
        )
        async with vm:
            vm.terminate()
        argv = self.recorded()["argv"]
        self.assertEqual(argv[:2], ["--image=image.raw", "--ephemeral"])
        self.assertIn(f"--machine={vm.name}", argv)
        self.assertIn(f"--vsock-cid={vm.cid}", argv)
        self.assertIn(f"--forward-journal={vm.journal_path}", argv)
        self.assertIn("--ram=1G", argv)
        self.assertIn("--tpm=no", argv)
        self.assertFalse(any(a.startswith("--secure-boot") for a in argv))
        credentials = [a for a in argv if a.startswith("--set-credential=")]
        self.assertEqual(
            credentials,
            [
                "--set-credential=a:1",
                "--set-credential=b:3",
                "--set-credential=c:back\\\\slash",
            ],
        )
        self.assertEqual(argv[-1], "quiet")
        env = self.recorded()["env"]
        self.assertEqual(env["SYSTEMD_VMSPAWN_QEMU_EXTRA"], "-device virtio-rng-pci")
        self.assertEqual(vm.journal_path.parent, self.tmp / "logs" / vm.name)
        self.assertIn("console says hello", vm.console_path.read_text())

    async def test_monitored(self) -> None:
        async with TaskGroup() as tg:
            vm, task = await tg.monitor_async_context(VM("image.raw"))
            self.assertFalse(task.done())
            vm.terminate()
        self.assertIsNone(task.exception())
        # The logs went with the temporary directory.
        self.assertFalse(vm.console_path.exists())

    async def test_error_stops_the_vm(self) -> None:
        async with asyncio.timeout(10):
            with self.assertRaises(ValueError):
                async with VM("image.raw"):
                    raise ValueError

    async def test_stuck_vm_is_killed(self) -> None:
        os.environ["FAKE_STUCK"] = "1"
        async with asyncio.timeout(10):
            async with VM("image.raw", stop_timeout=0.2) as vm:
                vm.terminate()
            async with TaskGroup() as tg:
                _, task = await tg.monitor_async_context(VM("image.raw", stop_timeout=0.2))
                task.cancel()

    async def test_boot_timeout(self) -> None:
        os.environ["FAKE_READY"] = "0"
        try:
            async with VM("image.raw", boot_timeout=0.5):
                self.fail("VM did not time out")
        except* TimeoutError as eg:
            self.assertIn("was not ready within 0.5s", str(_leaf(eg)))

    async def test_exit_before_ready(self) -> None:
        os.environ.update({"FAKE_READY": "0", "FAKE_EXIT": "0"})
        try:
            async with VM("image.raw"):
                self.fail("VM did not fail")
        except* UnexpectedExitError as eg:
            self.assertIn("exited with status 0 before it was ready", str(_leaf(eg)))

    async def test_exit_after_ready(self) -> None:
        for status in ("0", "99"):
            os.environ.update({"FAKE_EXIT": status, "FAKE_RUN": "0.2"})
            try:
                async with TaskGroup() as tg:
                    await tg.monitor_async_context(VM("image.raw"))
                self.fail("VM exit was not reported")
            except* UnexpectedExitError as eg:
                self.assertTrue(str(_leaf(eg)).endswith(f"exited with status {status}"))

    async def test_wait(self) -> None:
        os.environ.update({"FAKE_READY": "0", "FAKE_BOOT": "0.2", "FAKE_EXIT": "42"})
        async with TaskGroup() as tg:
            vm, task = await tg.monitor_async_context(VM("image.raw", expect_exit=True))
            self.assertEqual(await vm.wait(timeout=10), 42)
        self.assertIsNone(task.exception())

    async def test_exit_before_wait(self) -> None:
        os.environ.update({"FAKE_READY": "0", "FAKE_EXIT": "42"})
        async with VM("image.raw", expect_exit=True) as vm:
            assert vm._vmspawn is not None
            await vm._vmspawn.wait()
            # Time for an unexpected exit to be noticed.
            await asyncio.sleep(0.1)
            self.assertEqual(await vm.wait(timeout=10), 42)

    async def test_wait_timeout(self) -> None:
        async with VM("image.raw") as vm:
            with self.assertRaises(TimeoutError):
                await vm.wait(timeout=0.1)
            vm.terminate()

    async def test_transport(self) -> None:
        made: list[VM] = []
        ssh = SshTransport(["ssh", "host"])

        def transport(vm: VM) -> SshTransport:
            made.append(vm)
            return ssh

        vm = VM("image.raw", transport=transport)
        with self.assertRaises(RuntimeError):
            await vm.boot_id()
        async with vm:
            self.assertIs(vm.transport, ssh)
            self.assertIs(vm.transport, ssh)
            vm.terminate()
        self.assertEqual(made, [vm])

    def make_key(self, vm: VM) -> Path:
        """Put a key where vmspawn puts the one it generates."""
        runtime = self.tmp / "runtime"
        key = runtime / "systemd" / "vmspawn" / vm.name / "ed25519"
        key.parent.mkdir(parents=True)
        key.touch()
        os.environ["XDG_RUNTIME_DIR"] = str(runtime)
        return key

    async def test_varlink_http_transport(self) -> None:
        vm = VM("image.raw", transport=varlink_http_transport)
        key = self.make_key(vm)
        async with vm:
            transport = vm.transport
            assert isinstance(transport, VarlinkHttpTransport)
            self.assertEqual(transport.url, f"vsock+tls://{vm.cid}:1031")
            self.assertEqual(transport.env["VARLINK_SSH_KEY"], str(key))
            state = Path(transport.env["XDG_CONFIG_HOME"])
            self.assertTrue(state.is_dir())
            vm.terminate()
        # The pinned certificate went with the VM.
        self.assertFalse(state.exists())

    async def test_ssh_command(self) -> None:
        vm = VM("image.raw")
        with self.assertRaises(FileNotFoundError):
            vm.ssh_command()
        key = self.make_key(vm)
        self.assertEqual(vm.ssh_key, key)
        # Stands in for the ssh master, and records how it was started.
        ssh = self.tmp / "ssh"
        ssh.write_text(f'#!/bin/sh\necho "$@" >> {self.tmp / "ssh-calls"}\nexec sleep 1000\n')
        ssh.chmod(stat.S_IRWXU)
        async with vm:
            command = vm.ssh_command("alice")
            self.assertEqual(command[0], "ssh")
            self.assertEqual(command[command.index("-i") + 1], str(key))
            self.assertEqual(command[-1], f"alice@vsock/{vm.cid}")
            self.assertIn("ControlMaster=no", command)
            option = next(o for o in command if o.startswith("ControlPath="))
            self.assertEqual(Path(option.removeprefix("ControlPath=")).name, "%C")
            # Only root's commands share a connection, so only they start the master.
            await asyncio.sleep(0.2)
            self.assertFalse((self.tmp / "ssh-calls").exists())
            vm.ssh_command()
            await asyncio.sleep(0.2)
            master = (self.tmp / "ssh-calls").read_text().split()
            self.assertIn("ControlMaster=yes", master)
            self.assertEqual(master[-2:], ["-N", f"root@vsock/{vm.cid}"])
            vm.terminate()
        # The master went with the VM.
        self.assertTrue(vm._ssh_master is not None and vm._ssh_master.cancelled())
