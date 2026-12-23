# Deployment — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright 2026 Jeremy Hahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

No transport surface: the secure-memory budget is installed by the `qrdbd
start` process before any listener opens, and is not readable or settable
over REST, gRPC, QUIC, MCP, the Unix socket or the embedded API. An embedded
composer installs its own budget through `sdk/go/secure`
(`DiscoverLockedMemoryLimit`, `NewAllocatorWithinRLimit`, `SetAllocator`);
see [engineering.md](engineering.md).
