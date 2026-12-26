# Release — Public release readiness

> **Status: INFORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-24
> An evidence record; [architecture.md](architecture.md) is normative.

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

The evidence audit of the public-release checklist: the SPEC row
`release-readiness` in [docs/SPEC.md](../SPEC.md), tracked by issue #566.
Issue #566 is a checklist, not work; this page records, item by item,
whether the item is met today, the evidence for that state, and the next
action. [architecture.md](architecture.md) describes what a release is and
how it is cut; this page says how far the tree is from the first public one.

Audited on 2026-11-12 against `main` at `e8b579229d`, VERSION
`0.58.0-alpha`; re-audited on 2026-11-23 against the row #566 branch
(base `5dc90e44f3`), VERSION `0.58.0-alpha`; re-checked on 2026-11-23
against the row #566 tip `116f361dcc` (base `e0faf70e32`), VERSION
`0.58.0-alpha`, and on 2026-11-24 against the row #566 tip `22d15ca325`
(the main merge of 2026-11-24), VERSION `0.58.0-alpha`: the go.mod and
sdk/go/go.mod pins, VERSION, CHANGELOG `[Unreleased]`, the eight
`.github/workflows/` files, `deps-bump.yml` and `scans.yml` included,
with their jobs and `runs-on` values (item 11, the codex and the qwen
review jobs included), and the compatibility.md status are as recorded below, so every state
stands.

States:

- **met**: the evidence below holds on the audited tree.
- **not met**: work in this repository is needed.
- **waits on a lower project**: the item depends on a release of a project
  below go-qrdb in the dependency order (go-quicraft → go-qrdb → go-xkms →
  …); nothing in this repository can close it first.

## Checklist

| # | Item (issue #566) | State | Evidence | Next action |
|---|---|---|---|---|
| 1 | Every other Public release milestone issue closed or moved out | not met | The open SPEC rows marked planned in [docs/SPEC.md](../SPEC.md) belong to the milestone; this row is one of them. | Close or re-milestone each open issue of the milestone; re-audit when only #566 remains. |
| 2 | VERSION bumped and a CHANGELOG fragment | not met | [VERSION](../../VERSION) reads `0.58.0-alpha`, a pre-release; [CHANGELOG.md](../../CHANGELOG.md) has an `[Unreleased]` section and no release-candidate entry. | At the cut, set VERSION to the RC version and move `[Unreleased]` under it (`make release-alpha` path, see [architecture.md](architecture.md#who-creates-a-tag)). |
| 3 | No consumer pin decreased | met | Every in-house pin in [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod) is at or above the version the previous release used (go-codec v1.5.1-alpha, go-enclave v0.12.0-alpha, go-objstore v0.9.1-alpha, go-quicraft v0.24.3-alpha, go-truststrap v0.7.1-alpha). | Re-check at the cut: diff both go.mod files against the last tag; no line may go down. |
| 4 | Upstream go-codec at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-codec v1.5.1-alpha`. | Needs a go-codec RC tag, then a bump lane. |
| 5 | Upstream go-enclave at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-enclave v0.12.0-alpha` (#1654). | Needs a go-enclave RC tag, then a bump lane. |
| 6 | Upstream go-objstore at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-objstore v0.9.1-alpha`. | Needs a go-objstore RC tag, then a bump lane. |
| 7 | Upstream go-quicraft at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-quicraft v0.24.3-alpha`. | Needs a go-quicraft RC tag, then a bump lane. |
| 8 | Upstream go-truststrap at an RC or public release | waits on a lower project | [go.mod](../../go.mod): `go-truststrap v0.7.1-alpha`. | Needs a go-truststrap RC tag, then a bump lane. |
| 9 | Compatibility policy acknowledged | met | [compatibility.md](compatibility.md) is normative and adopts [choices A to G](compatibility.md#owner-choices) as recommended; [CHANGELOG.md](../../CHANGELOG.md) states the pre-1.0 rule and links it. | None; re-check at the cut. |
| 10 | No lab addresses, fleet hostnames or owner paths in tracked files, by a gate | not met | `make check-public-releasable`: exit 2 (make; the script exits 1). It fails closed: no fleet pattern file was readable (`$PUBLIC_RELEASE_PATTERNS_FILE` unset, no handbook or XDG copy), so it scanned nothing. `make check-publication-bound`: exit 0, 291 feature-folder files, this one included, under `docs/*/` publishable. `make release-alpha` requires `check-public-releasable` (Makefile release-alpha rule; test/buildgates/release_alpha_prereqs_test.go), so no tag is cut from an unscanned tree. | Run `make check-public-releasable` with the pattern file present (see [user.md](user.md)) and fix every hit; then mark met. |
| 11 | No internal-only workflow files | not met | `.github/workflows/` holds eight files. Kept as is (every job on `ubuntu-latest`): `batch.yml`, `deps-bump.yml`, `nightly.yml`, `release-lockstep.yml`, `release.yml`, `scans.yml`. Kept with a public runner: `ci.yml`. Its `preflight` job runs on a self-hosted runner for a push or a same-repository PR on GitHub (`vars.CI_PREFLIGHT_RUNS_ON`) and on `ubuntu-latest` otherwise, and picks the run's runners from the repository's hosted share and self-hosted pool counts (repository variables); a fork's PR, or a count that is unset or 0, sends every leg hosted. The hosted test and coverage legs `coverage`, `coverage-merge`, `coverage-fts`, `test-clusterproof`, `test-tags`, `test-sdk` and `fips` are pinned to `ubuntu-latest`, as are `test-typescript`, `clusterproof-soak`, `deps-bump-dispatch` and `signatures`; the self-hosted legs `docker-build`, `lint`, `lint-gates`, `image`, `integration-features`, `integration-standalone` and `soak` run on the preflight's Docker runner and `ci-gate` on its Docker-free runner, each a self-hosted runner or `ubuntu-latest` as the preflight chose. Not yet public: `code-review.yml`, whose `scope` and `gate` jobs run on `ubuntu-latest` but whose codex review job (`review`, with a `lab-string-ok:` waiver) and qwen review job (`review-opencode`) each run on a self-hosted runner with no hosted fallback. | Decide `code-review.yml`: give the codex and qwen review jobs a hosted fallback for a fork with no fleet, or remove the file before the flip; record why the `ci.yml` self-hosted legs stay; then mark met. |
| 12 | sdk/go tagged in lockstep with the root module | met | `.github/workflows/release-lockstep.yml` triggers on `v*`, `sdk/go/v*` and `sdk/**/v*` tags and fails a root `vX.Y.Z` pushed without `sdk/go/vX.Y.Z`; `make check-tag-lockstep` runs the same check before the atomic push; `release.yml` audits the lockstep tags. | Confirm at the first RC that `sdk/go/v<version>` is pushed atomically with `v<version>`. |

## Gate results

| Target | Exit code | Result |
|---|---|---|
| `make check-public-releasable` | 2 | FAIL, fail-closed: no fleet pattern file readable, so no rule was loaded. Not a finding against the tree; the gate did not run. |
| `make check-publication-bound` | 0 | ok (2026-11-23, 566 tip): scanned 329 of 329 feature-folder files, this one included, under `docs/*/`; all publishable. |

## Not met today

Items 1, 2, 10 and 11 need work here; items 4 to 8 wait on RC tags of the
lower projects, in dependency order.
