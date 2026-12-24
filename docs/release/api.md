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

**A release starts from a `v*` tag, and nothing else.** There are two ways a
tag is made (architecture.md): `make release-alpha`, run by hand, creates and
pushes the tags, and the push starts `.github/workflows/release.yml`; and
`.github/workflows/release-on-push.yml`, after CI passes on a push to `main`,
creates the next `-alpha` tags on that commit and then runs
`gh workflow run release.yml --ref <tag>`, because a tag pushed with the
workflow's own token starts no workflow. `release.yml` declares
`workflow_dispatch:` for that call, with no inputs, and its `validate` job
fails a dispatch on any ref that is not a tag. Either way the workflow takes
no inputs of its own — everything it checks comes from the tag
(`${{ github.ref_name }}`) and the repository content at the commit it
points to.

`release.yml` exposes two indirect side effects a caller can observe: its
`image` job pushes `ghcr.io/<repository owner>/go-qrdb:<version>` (the owner
lower-cased) after `reproducible-compare` passed, and once its `validate` and `gate` jobs pass, `publish` calls
the forge's own releases API
(`POST {{ github.api_url }}/repos/{owner}/{repo}/releases`) with the matching
`CHANGELOG.md` section as the release body (or, for an `-alpha` tag with no
section, the commits since the previous release tag), then attaches the
`make release-artifacts` binaries and `SHA256SUMS` to that release
(`.../releases/{id}/assets`). Those are the workflow's only writes;
everything before them is read-only re-verification of the tags already
published.

What a consumer sees is the published result: three Go module versions at one
commit, plus a release object carrying that version's notes, its binaries
and its image, as described in [architecture.md](architecture.md).
