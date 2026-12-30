#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Runs a command on a new pseudo-terminal, as its controlling terminal, the way
# a user at a terminal runs it, and types TEXT and a newline at each password
# prompt it shows. Prints what the terminal shows, and exits with the
# command's exit code, or 124 if it's still running after two minutes.
#
# type_at_prompt.py TEXT COMMAND [ARG...]
#

import os
import pty
import select
import signal
import sys
import time

PROMPT = b"Password: "
TIMEOUT = 120


def main():
    text = sys.argv[1].encode() + b"\n"
    pid, master = pty.fork()

    if pid == 0:
        os.execvp(sys.argv[2], sys.argv[2:])

    shown = b""
    answered = 0
    deadline = time.monotonic() + TIMEOUT

    while True:
        left = deadline - time.monotonic()

        if left <= 0:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            sys.stdout.write(shown.decode("utf-8", "replace"))
            print("type_at_prompt.py: timed out")
            return 124

        ready, _, _ = select.select([master], [], [], left)

        if not ready:
            continue

        # Once the command closes the terminal, a read fails with EIO on
        # Linux, and returns nothing on macOS.
        try:
            data = os.read(master, 65536)
        except OSError:
            break

        if not data:
            break

        shown += data

        # Each prompt not yet answered gets the text.
        while shown.count(PROMPT) > answered:
            os.write(master, text)
            answered += 1

    os.close(master)
    _, status = os.waitpid(pid, 0)
    sys.stdout.write(shown.decode("utf-8", "replace"))

    return os.waitstatus_to_exitcode(status)


if __name__ == "__main__":
    sys.exit(main())
