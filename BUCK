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

# `bin/tine box` runs this target.
command_alias(
    name = "box",
    exe = ":dev.box",
)

_PY_DIRS = "./barrage ./integration ./tests"

# These run on the whole checkout, which the sandbox mounts, so there are no sources to list.
[
    box.sh_test(
        name = name,
        box = ":dev.box",
        distributed = False,
        script = "{} {}".format(command, _PY_DIRS),
    )
    for name, command in {
        "codespell": "codespell",
        "mypy": "mypy",
        "ruff-check": "ruff check",
        "ruff-format": "ruff format --check",
        "ty": "ty check",
    }.items()
]

box.sh_test(
    name = "unittest",
    box = ":dev.box",
    distributed = False,
    script = 'exec python3 -m barrage -t ./tests "$@"',
)

# The box keeps the PATH of the host when it is run, so name its own ruff.
command_alias(
    name = "fmt",
    args = [
        "sh",
        "-c",
        "/usr/bin/ruff format {0} && /usr/bin/ruff check --fix {0}".format(_PY_DIRS),
    ],
    exe = ":dev.box",
)
