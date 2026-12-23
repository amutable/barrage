# SPDX-License-Identifier: MIT

load("@tine//box:defs.bzl", "box")

box.new(
    name = "dev.box",
    packages = [
        "bash",
        "codespell",
        "coreutils",
        "gh",
        "git-core",
        "just",
        # sftp-server, for tests/test_sftp.py
        "openssh-server",
        "python3",
        "python3-mypy",
        "ruff",
        "ty",
        "uv",
    ],
    release = "catalog//:fedora.rawhide.release",
)
