# Release — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-23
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

**There is no transport API for this feature.** Releasing is repository
tooling, not a capability of a running node, so none of the six transports
(REST, gRPC, Unix, QUIC, MCP, embedded) exposes it.

**The entry points are pushes to main and root module tags.**
`make release-alpha`, run by hand, creates and pushes the module tags
(architecture.md). Main pushes automatically publish a commit-specific alpha
pre-release, using VERSION at the pushed commit. The workflow has no
workflow-dispatch input.

`release.yml` validates and gates the commit, then pushes the image to
`ghcr.io/<repository owner>/go-qrdb`. The publish job calls the forge's releases
API (`POST {{ github.api_url }}/repos/{owner}/{repo}/releases`) and attaches
all the checked `make release-assets` outputs, including binaries and
checksums. Main releases use a commit-specific tag and notes from Git history.
Root module tag releases use the tag version and the matching CHANGELOG.md
section when present. Consumers can obtain the image, binaries and checksums
from each alpha pre-release. Module versions continue to be published in
lockstep as described in [architecture.md](architecture.md).
