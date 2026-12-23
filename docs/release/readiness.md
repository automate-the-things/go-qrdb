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
itself; this page records, item by item, whether the item is met today, the
evidence for that state, and the next action. [architecture.md](architecture.md)
describes what a release is and how it is cut; this page says how far the tree
is from the first public one.

The audit was first run on 2026-11-12 and re-checked through 2026-11-24, when
VERSION read `0.58.0-alpha`. Rows whose evidence names a version, a pin or a
workflow file list were re-read against the current tree on the date of the
last docs sweep: VERSION now reads `0.59.1-alpha`, the pins are those in
[go.mod](../../go.mod) (see items 3 to 8), and `.github/workflows/` holds 18
files rather than the eight the earlier audit counted. The states below were
not re-derived beyond those facts.

States:

- **met**: the evidence below holds on the audited tree.
- **not met**: work in this repository is needed.
- **waits on a lower project**: the item depends on a release of a project
  below go-qrdb in the dependency order (go-quicraft → go-qrdb → go-xkms →
  …); nothing in this repository can close it first.

## Checklist

| # | Item | State | Evidence | Next action |
|---|---|---|---|---|
| 1 | Every other Public release milestone issue closed or moved out | not met | The open SPEC rows marked planned in [docs/SPEC.md](../SPEC.md) belong to the milestone; this row is one of them. | Close or re-milestone each open issue of the milestone; re-audit when only the readiness row remains. |
| 2 | VERSION bumped and a CHANGELOG fragment | not met | [VERSION](../../VERSION) reads `0.59.1-alpha`, a pre-release; [CHANGELOG.md](../../CHANGELOG.md) has an `[Unreleased]` section and no release-candidate entry. | At the cut, set VERSION and move `[Unreleased]` under it. `make release-alpha` and the Release workflow both refuse an `-rc.N` version, so an RC needs a tagging path first (see [architecture.md](architecture.md#who-creates-a-tag)). |
| 3 | No consumer pin decreased | met | Every in-house pin in [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod) is at or above the version the previous release used (go.mod now: go-codec v1.5.1-alpha, go-enclave v0.13.1-alpha, go-objstore v0.9.2-alpha, go-quicraft v1.0.0-rc.2, go-truststrap v0.7.1-alpha). | Re-check at the cut: diff both go.mod files against the last tag; no line may go down. |
| 4 | Upstream go-codec at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-codec v1.5.1-alpha`. | Needs a go-codec RC tag, then a bump lane. |
| 5 | Upstream go-enclave at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-enclave v0.13.1-alpha`. | Needs a go-enclave RC tag, then a bump lane. |
| 6 | Upstream go-objstore at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-objstore v0.9.2-alpha`. | Needs a go-objstore RC tag, then a bump lane. |
| 7 | Upstream go-quicraft at an RC or public release | met | [go.mod](../../go.mod): `go-quicraft v1.0.0-rc.2`, a release candidate. | Re-check at the cut that the pin is at or above the RC the release needs. |
| 8 | Upstream go-truststrap at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-truststrap v0.7.1-alpha`. | Needs a go-truststrap RC tag, then a bump lane. |
| 9 | Compatibility policy acknowledged | met | [compatibility.md](compatibility.md) is normative and adopts [choices A to G](compatibility.md#owner-choices) as recommended; [CHANGELOG.md](../../CHANGELOG.md) states the pre-1.0 rule and links it. | None; re-check at the cut. |
| 10 | No lab addresses, fleet hostnames or owner paths in tracked files, by a gate | not met | `make check-public-releasable`: exit 2 (make; the script exits 1). It fails closed: no fleet pattern file was readable (`$PUBLIC_RELEASE_PATTERNS_FILE` unset, no handbook or XDG copy), so it scanned nothing. `make check-publication-bound`: exit 0, 291 feature-folder files, this one included, under `docs/*/` publishable. `make release-alpha` requires `check-public-releasable` (Makefile release-alpha rule; test/buildgates/release_alpha_prereqs_test.go), so no tag is cut from an unscanned tree. | Run `make check-public-releasable` with the pattern file present (see [user.md](user.md)) and fix every hit; then mark met. |
| 11 | No internal-only workflow files | not met | At the 2026-11-24 audit `.github/workflows/` held eight files and `code-review.yml` was the one not yet public: its `scope` and `gate` jobs run on `ubuntu-latest`, but its codex review job (`review`, with a `lab-string-ok:` waiver) and qwen review job (`review-opencode`) each ran on a self-hosted runner with no hosted fallback. `ci.yml` was kept with a public runner: its `preflight` job picks the run's runners from the repository's hosted share and self-hosted pool counts (repository variables); a fork's PR, or a count that is unset or 0, sends every leg hosted. The directory now holds 18 files (`automerge.yml`, `batch.yml`, `ci-budget.yml`, `ci.yml`, `code-review-claude.yml`, `code-review-on-ci.yml`, `code-review.yml`, `codeql.yml`, `deps-bump.yml`, `failure-issue.yml`, `nightly.yml`, `pr-closed.yml`, `release-lockstep.yml`, `release-on-push.yml`, `release.yml`, `scans.yml`, `signatures.yml`, `toolchain-image.yml`); the runner assignment of the files added since was not re-audited. | Re-audit every workflow file's `runs-on` values; decide `code-review.yml`: give its review jobs a hosted fallback for a fork with no fleet, or remove the file before the flip; record why the `ci.yml` self-hosted legs stay; then mark met. |
| 12 | sdk/go tagged in lockstep with the root module | met | `.github/workflows/release-lockstep.yml` triggers on `v*`, `sdk/go/v*` and `sdk/**/v*` tags and fails a root `vX.Y.Z` pushed without `sdk/go/vX.Y.Z`; `make check-tag-lockstep` runs the same check before the atomic push; `release.yml` audits the lockstep tags. | Confirm at the first RC that `sdk/go/v<version>` is pushed atomically with `v<version>`. |

## Gate results

| Target | Exit code | Result |
|---|---|---|
| `make check-public-releasable` | 2 | FAIL, fail-closed: no fleet pattern file readable, so no rule was loaded. Not a finding against the tree; the gate did not run. |
| `make check-publication-bound` | 0 | ok (2026-11-23): scanned 329 of 329 feature-folder files, this one included, under `docs/*/`; all publishable. |

## Not met today

Items 1, 2, 10 and 11 need work here; items 4, 5, 6 and 8 wait on RC tags of
the lower projects, in dependency order.
