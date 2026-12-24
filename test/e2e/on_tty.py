#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Runs a command with its standard output and standard error on a
# pseudo-terminal, and prints what the terminal shows: each line from its last
# carriage return on, without the erase-line sequence. Exits with the
# command's exit code.
#
# on_tty.py COMMAND [ARG...]
#

import os
import pty
import subprocess
import sys


def main():
    master, slave = pty.openpty()
    proc = subprocess.Popen(sys.argv[1:], stdin=subprocess.DEVNULL,
                            stdout=slave, stderr=slave)
    os.close(slave)
    chunks = []

    # Once the command closes the terminal, a read fails with EIO on Linux,
    # and returns nothing on macOS.
    while True:
        try:
            data = os.read(master, 65536)
        except OSError:
            break

        if not data:
            break

        chunks.append(data)

    os.close(master)
    rc = proc.wait()

    # The terminal ends lines in \r\n.
    for line in b"".join(chunks).decode("utf-8", "replace").split("\n"):
        print(line.rstrip("\r").replace("\x1b[K", "").rsplit("\r", 1)[-1])

    return rc


if __name__ == "__main__":
    sys.exit(main())
