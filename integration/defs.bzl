# SPDX-License-Identifier: MIT

"""vm_test(), which boots a disk image and runs our VM tests against it."""

load("@tine//box:defs.bzl", "box")

def _vm_test_impl(ctx: AnalysisContext) -> list[Provider]:
    # varlinkctl and barrage look for a helper named like the scheme of the address.
    bridges = ctx.actions.symlinked_dir("varlink-bridges", {"vsock+tls": ctx.attrs.varlinkctl_http})
    command = cmd_args(
        # Only a relaxed box gets /dev/kvm and vsock from the host.
        box.run(box = ctx.attrs.box[box.Info], relaxed = True),
        "env",
        cmd_args(ctx.attrs.image, format = "BARRAGE_TEST_IMAGE={}"),
        cmd_args(bridges, format = "SYSTEMD_VARLINK_BRIDGES_DIR={}"),
        "python3",
        "-m",
        "barrage",
        "-t",
        "./integration",
    )
    return [
        DefaultInfo(),
        RunInfo(args = command),
        ExternalRunnerTestInfo(
            type = "custom",
            command = [command],
            default_executor = CommandExecutorConfig(local_enabled = True, remote_enabled = False),
        ),
    ]

vm_test = rule(
    doc = "Boot `image` and run the tests in ./integration against it.",
    impl = _vm_test_impl,
    attrs = {
        # tine's own box for running VMs. It has vmspawn, qemu, swtpm and ssh.
        "box": attrs.dep(providers = [box.Info], default = "tine//distribution:tools.box"),
        "image": attrs.source(doc = "the disk image to boot"),
        "varlinkctl_http": attrs.source(doc = "the client for the varlink-httpd in the image"),
    },
)
