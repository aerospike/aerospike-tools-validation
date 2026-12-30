#!/bin/bash
# Copyright 2015 Aerospike
# SPDX-License-Identifier: Apache-2.0

valgrind --leak-resolution=high --track-fds=yes --leak-check=full --show-reachable=yes --suppressions=val.supp ${*}

