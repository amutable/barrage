# AGENTS.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## General

- Always line break documents and plans at 109 columns to keep them readable on small panes

## Commands

The tools come from a pinned box that `bin/tine` builds, so nothing has to be installed on the host.

- **Run every check and test:** `bin/tine test`
- **Check (format, lint, spell, type-check):** `bin/tine check`
- **Auto-format:** `bin/tine fmt`
- **Run all unit tests:** `bin/tine unittest`
- **Run specific tests:** `bin/tine unittest test_framework.py` or `bin/tine unittest test_framework.py::TestClassName::test_method`,
  with paths relative to `tests/`
- **Run the tests that boot a VM:** `bin/tine integration`, with the same selection as `unittest`. They are skipped
  without `/dev/kvm`.
- **Run one check only:** `bin/tine buck test //:mypy`
- **Open a shell in the box:** `bin/tine box`

## Architecture

Barrage is a concurrent async test framework for Python 3.12+ with zero external dependencies. It uses itself to run its own tests.

## Python guidelines

- Don't use `TypeVar`, use the new generics syntax added in python 3.12.
- When setting up something that needs to be cleaned up, always use context managers to ensure proper cleanup. Use ExitStack or AsyncExitStack where needed to manage context managers.
- Never use `from __future__ import annotations`
- Always use `Self` to refer to a class's type within its definition instead of string types.

## Commit guidelines

- Always do Signed off by for commits
