# SPDX-License-Identifier: MIT

"""
Tests of :mod:`barrage.vmspawn` and :mod:`barrage.systemd` against a real image.

They run only when ``BARRAGE_TEST_IMAGE`` names a disk image with a recent systemd, and boot
it once for each transport in ``BARRAGE_TEST_TRANSPORTS`` (``ssh`` by default, also
``varlink-http``). ``BARRAGE_TEST_VMSPAWN_ARGS`` adds arguments for vmspawn, such as
``--image-format=qcow2``. The commands they run are in coreutils.
"""

import asyncio
import os
import shlex
import subprocess
from collections.abc import Callable
from typing import ClassVar

from barrage import PIPE, MonitoredTestCase, SkipTest, run, varlink
from barrage.systemd import Transport
from barrage.vmspawn import VM, ssh_transport, varlink_http_transport

IMAGE = os.environ.get("BARRAGE_TEST_IMAGE")
TRANSPORTS = os.environ.get("BARRAGE_TEST_TRANSPORTS", "ssh").split(",")
VMSPAWN_ARGS = shlex.split(os.environ.get("BARRAGE_TEST_VMSPAWN_ARGS", ""))

UNIT = """\
[Service]
Type=oneshot
ExecStart=echo started by barrage
"""


class _ImageTests(MonitoredTestCase):
    __test__ = False
    TRANSPORT: ClassVar[str]
    vm: VM

    @classmethod
    async def setUpClass(cls) -> None:
        await super().setUpClass()
        if IMAGE is None:
            raise SkipTest("BARRAGE_TEST_IMAGE is not set")
        if cls.TRANSPORT not in TRANSPORTS:
            raise SkipTest(f"{cls.TRANSPORT} is not in BARRAGE_TEST_TRANSPORTS")
        transport: Callable[[VM], Transport] = (
            ssh_transport if cls.TRANSPORT == "ssh" else varlink_http_transport
        )
        vm = VM(IMAGE, transport=transport, vmspawn_args=VMSPAWN_ARGS, label=cls.__name__)
        cls.vm, _ = await cls.monitor_async_context(vm)

    async def test_call(self) -> None:
        reply = await self.vm.call("io.systemd.Manager.Describe")
        self.assertIsNotNone(reply["runtime"]["FinishTimestamp"])
        with self.assertRaises(varlink.VarlinkError):
            await self.vm.call("io.systemd.Manager.Nope")
        replies = [r async for r in self.vm.more("io.systemd.Unit.List")]
        self.assertGreater(len(replies), 10)

    async def test_units(self) -> None:
        await self.vm.wait_for_unit("basic.target", timeout=60)
        unit = await self.vm.describe_unit("basic.target")
        self.assertEqual(unit["runtime"]["ActiveState"], "active")
        await self.vm.write_text("/run/systemd/system/barrage-test.service", UNIT)
        await self.vm.call("io.systemd.Manager.Reload")
        await self.vm.start_unit("barrage-test.service", wait=True)
        entries = await self.vm.journal(units=["barrage-test.service"])
        self.assertIn("started by barrage", [e["MESSAGE"] for e in entries])
        with self.assertRaises(subprocess.CalledProcessError):
            await self.vm.start_unit("barrage-does-not-exist.service")

    async def test_journal(self) -> None:
        self.assertEqual(len(await self.vm.journal(limit=5)), 5)
        self.assertGreater(len(await self.vm.journal()), 100)

    async def test_run(self) -> None:
        result = await self.vm.run(["echo", "hello", "world"])
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, "hello world\n", None))
        result = await self.vm.run(["ls", "/nonexistent"], check=False)
        self.assertEqual(result.returncode, 2)
        self.assertIn("No such file or directory", result.stdout)
        result = await self.vm.run(["id", "-un"], user="nobody")
        self.assertEqual(result.stdout, "nobody\n")
        result = await self.vm.run(["seq", "5000"])
        self.assertEqual(result.stdout, "".join(f"{i}\n" for i in range(1, 5001)))
        with self.assertRaises(RuntimeError):
            await self.vm.run(["seq", "12000"])

    async def test_run_concurrently(self) -> None:
        results = await asyncio.gather(*(self.vm.run(["echo", str(i)]) for i in range(20)))
        self.assertEqual([r.stdout for r in results], [f"{i}\n" for i in range(20)])

    async def test_run_timeout(self) -> None:
        with self.assertRaises(TimeoutError):
            await self.vm.run(["sleep", "600"], timeout=2)
        units = await self.vm.run(["systemctl", "list-units", "--no-legend", "barrage-run-*"])
        self.assertNotIn("sleep", units.stdout)

    async def test_files(self) -> None:
        async with self.vm.sftp() as sftp:
            await sftp.mkdir("/var/tmp/barrage/a", parents=True)
        await self.vm.mkdir("/var/tmp/barrage/a", parents=True)
        await self.vm.write_text("/var/tmp/barrage/a/f", "hello", mode=0o600)
        self.assertEqual(await self.vm.read_text("/var/tmp/barrage/a/f"), "hello")
        stat = await self.vm.run(["stat", "-c", "%a", "/var/tmp/barrage/a/f"])
        self.assertEqual(stat.stdout, "600\n")
        data = os.urandom(3 << 20)
        await self.vm.write_bytes("/var/tmp/barrage/a/g", data)
        self.assertEqual(await self.vm.read_bytes("/var/tmp/barrage/a/g"), data)
        self.assertEqual(await self.vm.listdir("/var/tmp/barrage/a"), ["f", "g"])
        await self.vm.rename("/var/tmp/barrage/a/f", "/var/tmp/barrage/a/g")
        self.assertEqual(await self.vm.read_text("/var/tmp/barrage/a/g"), "hello")
        await self.vm.unlink("/var/tmp/barrage/a/g")
        self.assertFalse(await self.vm.exists("/var/tmp/barrage/a/g"))
        await self.vm.rmdir("/var/tmp/barrage/a")
        self.assertTrue(await self.vm.exists("/var/tmp/barrage"))
        self.assertFalse(await self.vm.exists("/var/tmp/barrage/a"))

    async def test_ssh(self) -> None:
        if self.TRANSPORT != "ssh":
            self.skipTest("the image may have no ssh server")
        result = await run([*self.vm.ssh_command(), "echo", "hello"], stdout=PIPE)
        self.assertEqual(result.stdout, b"hello\n")


class TestImageSsh(_ImageTests):
    __test__ = True
    TRANSPORT = "ssh"


class TestImageVarlinkHttp(_ImageTests):
    __test__ = True
    TRANSPORT = "varlink-http"


class TestReboot(MonitoredTestCase):
    async def test_reboot(self) -> None:
        if IMAGE is None:
            self.skipTest("BARRAGE_TEST_IMAGE is not set")
        vm, _ = await self.monitor_async_context(VM(IMAGE, vmspawn_args=VMSPAWN_ARGS))
        before = await vm.boot_id()
        await vm.write_text("/var/tmp/barrage-marker", "kept")
        await vm.reboot()
        self.assertNotEqual(await vm.boot_id(), before)
        self.assertEqual(await vm.read_text("/var/tmp/barrage-marker"), "kept")


EXIT_UNIT = """\
[Unit]
SuccessAction=exit
SuccessActionExitStatus=42

[Service]
Type=oneshot
ExecStart=systemctl --version
"""


class TestExitStatus(MonitoredTestCase):
    async def test_wait(self) -> None:
        if IMAGE is None:
            self.skipTest("BARRAGE_TEST_IMAGE is not set")
        credentials = {
            "systemd.extra-unit.barrage-exit.service": EXIT_UNIT,
            "systemd.unit-dropin.basic.target": "[Unit]\nWants=barrage-exit.service\n",
        }
        vm = VM(IMAGE, vmspawn_args=VMSPAWN_ARGS, credentials=credentials, expect_exit=True)
        vm, _ = await self.monitor_async_context(vm)
        self.assertEqual(await vm.wait(timeout=600), 42)
