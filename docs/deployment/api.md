# Deployment — API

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

No transport surface: the secure-memory budget is installed by the `qrdbd
start` process before any listener opens, and is not readable or settable
over REST, gRPC, QUIC, MCP, the Unix socket or the embedded API. An embedded
composer installs its own budget through `sdk/go/secure`
(`DiscoverLockedMemoryLimit`, `NewAllocatorWithinRLimit`, `SetAllocator`);
see [engineering.md](engineering.md).
