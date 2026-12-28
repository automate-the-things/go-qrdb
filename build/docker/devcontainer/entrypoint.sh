#!/bin/sh
# Copyright (c) 2026 Jeremy Hahn
# Copyright (c) 2026 Automate The Things, LLC
#
# This file is part of go-qrdb.
#
# go-qrdb is dual-licensed:
#
# 1. GNU Affero General Public License v3.0 (AGPL-3.0)
#    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
#
# 2. Commercial License
#    Contact licensing@automatethethings.com for commercial licensing options.

# quic-go needs UDP buffers of at least 7168 KiB.
sysctl -w net.core.rmem_max=7500000 >/dev/null 2>&1 || true
sysctl -w net.core.wmem_max=7500000 >/dev/null 2>&1 || true

# Mark the workspace as a safe git directory so that Go tooling and
# golangci-lint can read VCS metadata when the repo is volume-mounted
# from a host user with a different UID.
git config --global --add safe.directory /workspace/go-qrdb 2>/dev/null || true
git config --global --add safe.directory /workspace/go-quicraft 2>/dev/null || true
git config --global --add safe.directory /workspace/go-truststrap 2>/dev/null || true

# Probe for NVIDIA GPU and log status for diagnostics.
if command -v nvidia-smi >/dev/null 2>&1 && [ -e /dev/nvidia0 ]; then
    echo "GPU: NVIDIA device detected"
    nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv,noheader 2>/dev/null || true
else
    echo "GPU: not detected (CPU-only mode)"
fi

exec "$@"
