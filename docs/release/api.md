# Release — API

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
lower-cased), and once every other job has passed, `publish` calls
the forge's own releases API
(`POST {{ github.api_url }}/repos/{owner}/{repo}/releases`) with the matching
`CHANGELOG.md` section as the release body (or, for an `-alpha` tag with no
section, the commits since the previous release tag) followed by an `## Assets`
list, marking an `-alpha` release as a pre-release. It then attaches every file
`make release-assets` built to that release, through the release's
`upload_url`. The image, the release and its assets are the workflow's only
published writes; every job before them only re-verifies the tagged tree.

What a consumer sees is the published result: three Go module versions at one
commit, a release carrying that version's notes and assets, and the container
image, as described in [architecture.md](architecture.md).
