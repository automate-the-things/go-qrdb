# Release — Public release readiness

> **Status: REFERENCE** · Last verified: 2026-11-24
> The state of the public-release checklist; [architecture.md](architecture.md) is normative.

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

The public-release checklist of the SPEC row `release-readiness` in
[docs/SPEC.md](../SPEC.md): for each item, whether the tree meets it, the
evidence, and the next action. [architecture.md](architecture.md) describes what
a release is and how it is cut.

States:

- **met**: the evidence below holds on the tree.
- **not met**: work in this repository is needed.
- **waits on a lower project**: the item depends on a release of a project
  below go-qrdb in the dependency order (go-quicraft → go-qrdb → go-xkms →
  …); nothing in this repository can close it first.

## Checklist

| # | Item | State | Evidence | Next action |
|---|---|---|---|---|
| 1 | Every other Public release milestone issue closed or moved out | not met | The open SPEC rows marked planned in [docs/SPEC.md](../SPEC.md) belong to the milestone; this row is one of them. | Close or re-milestone each open issue of the milestone; re-audit when only this row remains. |
| 2 | VERSION bumped and a CHANGELOG fragment | not met | [VERSION](../../VERSION) names an `-alpha` version, and [CHANGELOG.md](../../CHANGELOG.md) has no release-candidate entry. | At the cut, set VERSION and assemble the changelog. `make release-alpha` and the Release workflow both refuse an `-rc.N` version, so an RC needs a tagging path first. |
| 3 | No consumer pin decreased | met | Every in-house pin in [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod) is at or above the version the previous release used (go-codec v1.5.1-alpha, go-enclave v0.13.1-alpha, go-objstore v0.9.2-alpha, go-quicraft v1.0.0-rc.2, go-truststrap v0.7.1-alpha). | Re-check at the cut: diff both go.mod files against the last tag; no line may go down. |
| 4 | Upstream go-codec at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-codec v1.5.1-alpha`. | Needs a go-codec RC tag, then a bump lane. |
| 5 | Upstream go-enclave at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-enclave v0.13.1-alpha`. | Needs a go-enclave RC tag, then a bump lane. |
| 6 | Upstream go-objstore at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-objstore v0.9.2-alpha`. | Needs a go-objstore RC tag, then a bump lane. |
| 7 | Upstream go-quicraft at an RC or public release | met | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-quicraft v1.0.0-rc.2`. | None; re-check at the cut. |
| 8 | Upstream go-truststrap at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-truststrap v0.7.1-alpha`. | Needs a go-truststrap RC tag, then a bump lane. |
| 9 | Compatibility policy acknowledged | met | [compatibility.md](compatibility.md) is normative and adopts [choices A to G](compatibility.md#owner-choices) as recommended; [CHANGELOG.md](../../CHANGELOG.md) states the pre-1.0 rule and links it. | None; re-check at the cut. |
| 10 | No lab addresses, fleet hostnames or owner paths in tracked files, by a gate | not met | `make check-public-releasable` is the gate, and `make release-alpha` requires it. It fails closed: with no pattern file it scans nothing and fails. No passing run is recorded here. | Run `make check-public-releasable` with the pattern file present (see [user.md](user.md)) and fix every hit; then mark met. |
| 11 | No internal-only workflow files | not met | `code-review.yml` runs its `review` and `review-opencode` jobs on self-hosted runners with no hosted fallback. `ci.yml`'s image, lint and unit jobs run on the runner `preflight` picks, which may be self-hosted. | Give the two review jobs a hosted fallback or remove the file before publication, and record why the `ci.yml` self-hosted jobs stay. |
| 12 | sdk/go tagged in lockstep with the root module | met | `.github/workflows/release-lockstep.yml` triggers on `v*`, `sdk/go/v*` and `sdk/**/v*` tags and fails a root `vX.Y.Z` pushed without `sdk/go/vX.Y.Z`; `make check-tag-lockstep` runs the same check before the atomic push; `release.yml` audits the lockstep tags. | Confirm at the first RC that `sdk/go/v<version>` is pushed atomically with `v<version>`. |

## Not met today

Items 1, 2, 10 and 11 need work here; items 4, 5, 6 and 8 wait on RC tags of the
lower projects, in dependency order.
