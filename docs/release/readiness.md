# Release — Public release readiness

> **Status: INFORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-24
> An evidence record; [architecture.md](architecture.md) is normative.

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

The evidence audit of the public-release checklist: the SPEC row
`release-readiness` in [docs/SPEC.md](../SPEC.md). The checklist is not work
itself; this page records, item by item, whether the item is met, the
evidence for that state, and the next action. [architecture.md](architecture.md)
describes what a release is and how it is cut; this page says how far the tree
is from the first public one.

States:

- **met**: the evidence below holds on the tree.
- **not met**: work in this repository is needed.
- **at the cut**: decided when the release is cut.
- **waits on a lower project**: the item depends on a release of a project
  below go-qrdb in the dependency order (go-quicraft → go-qrdb → go-xkms →
  …); nothing in this repository can close it first.

## Checklist

| # | Item | State | Evidence | Next action |
|---|---|---|---|---|
| 1 | Every other Public release milestone issue closed or moved out | not met | [docs/SPEC.md](../SPEC.md) still has rows marked planned; this item's row is one of them. | Close or re-milestone each open issue of the milestone; re-audit when only the readiness row remains. |
| 2 | VERSION bumped and a CHANGELOG fragment | not met | [VERSION](../../VERSION) reads `0.59.1-alpha`, a pre-release; [CHANGELOG.md](../../CHANGELOG.md) has no release-candidate entry. | At the cut, set VERSION and assemble the changelog fragments under it. `make release-alpha` and the Release workflow both refuse an `-rc.N` version, so an RC needs a tagging path first (see [architecture.md](architecture.md#who-creates-a-tag)). |
| 3 | No consumer pin decreased | at the cut | The in-house pins are in [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod) (go.mod: go-codec v1.5.1-alpha, go-enclave v0.13.1-alpha, go-objstore v0.9.2-alpha, go-quicraft v1.0.0-rc.2, go-truststrap v0.7.1-alpha). | Diff both go.mod files against the last tag; no line may go down. |
| 4 | Upstream go-codec at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-codec v1.5.1-alpha`. | Needs a go-codec RC tag, then a pin bump. |
| 5 | Upstream go-enclave at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-enclave v0.13.1-alpha`. | Needs a go-enclave RC tag, then a pin bump. |
| 6 | Upstream go-objstore at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-objstore v0.9.2-alpha`. | Needs a go-objstore RC tag, then a pin bump. |
| 7 | Upstream go-quicraft at an RC or public release | met | [go.mod](../../go.mod): `go-quicraft v1.0.0-rc.2`, a release candidate. | Check at the cut that the pin is at or above the RC the release needs. |
| 8 | Upstream go-truststrap at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-truststrap v0.7.1-alpha`. | Needs a go-truststrap RC tag, then a pin bump. |
| 9 | Compatibility policy acknowledged | met | [compatibility.md](compatibility.md) is normative and settles [its policy choices](compatibility.md#policy-choices); [CHANGELOG.md](../../CHANGELOG.md) states the pre-1.0 rule and links it. | None; check at the cut. |
| 10 | No lab addresses, fleet hostnames or owner paths in tracked files, by a gate | not met | `make check-public-releasable` is the gate. It fails when it can read no pattern file, so it never passes without rules. `ci.yml` runs it only when `PUBLIC_RELEASE_PATTERNS` is set, and warns otherwise; `make release-alpha` requires it. The tree records no clean scan. | Run `make check-public-releasable` with the pattern file present (see [user.md](user.md)) and fix every hit; then mark met. |
| 11 | No internal-only workflow files | not met | `.github/workflows/` holds 18 files. The review jobs of `code-review.yml` run on self-hosted runners (`codex`, `qwen`), and the review job of `code-review-claude.yml` on `claude`; none has a hosted fallback. `ci.yml` picks the runners of many jobs in `preflight` from repository variables, and uses hosted runners for a fork's pull request or when a count is unset or 0. | Decide the review workflows: give their review jobs a hosted fallback for a fork with no fleet, or remove them before the repository goes public; record why `ci.yml` keeps self-hosted legs; then mark met. |
| 12 | sdk/go tagged in lockstep with the root module | met | `.github/workflows/release-lockstep.yml` triggers on `v*`, `sdk/go/v*` and `sdk/**/v*` tags; `make check-tag-lockstep` runs the same check before the atomic push; `release.yml` audits the lockstep tags. | Confirm at the first RC that `sdk/go/v<version>` is pushed atomically with `v<version>`. |

## Not met today

Items 1, 2, 10 and 11 need work here; items 4, 5, 6 and 8 wait on RC tags of
the lower projects, in dependency order. Item 3 is checked at the cut.

## linux/arm64 integration run

[engineering.md](engineering.md) asks for one run of the integration suite on a
linux/arm64 host before the release candidate, recorded here with the host's
architecture, the commit, the date and each target's result. None is recorded.
