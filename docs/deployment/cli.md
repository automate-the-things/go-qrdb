# Deployment — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-23
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
-->

No verbs of its own. The one flag involved is `qrdbd start
--server-secure-memory-budget-mib` (int64 MiB, default `0` = derive from the host),
documented with its environment and YAML forms in
[../configuration/cli.md](../configuration/cli.md#secure-memory-budget).

One environment variable is read by `qrdbd start` and by the `qrdb` desktop and
CLI binary, and is deliberately not a configuration key: `QRDB_SECURE_ALLOW_PROCESS_INSPECTION=true` leaves the
process readable by a debugger, with a warning logged at start (see
[user.md](user.md#attaching-a-debugger)). Unset is the default and the only
production setting.

Run-time settings the host supplies:

```bash
docker run --cap-add IPC_LOCK --ulimit memlock=-1:-1 <image> start --config /etc/qrdb/qrdb.yaml
ulimit -l unlimited && <install-dir>/qrdbd start --config /etc/qrdb/qrdb.yaml
```
