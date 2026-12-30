# Release — Public release readiness

> **Status: INFORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-29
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
`release-readiness` in [docs/SPEC.md](../SPEC.md), tracked by issue #3721,
which takes the place of #566. This page records, item by item, whether the
item is met today, the evidence for that state, and the next action.
[architecture.md](architecture.md) describes what a release is and how it is
cut; this page says how far the tree is from the first public one.

Audited on 2026-12-29 against `main` at `4345e6e3f4`, VERSION
`0.59.1-alpha`. Every state, version, workflow file and gate result below is
that commit's. The audit read the tree; it did not read repository
variables, secrets or earlier CI runs. The issue counts of item 1 and the
published tags of items 3 and 12 were read from the forge on the same day.

States:

- **met**: the evidence below holds on the audited tree.
- **not met**: work in this repository is needed.
- **waits on a lower project**: the item depends on a release of a project
  below go-qrdb in the dependency order (go-quicraft → go-qrdb → go-xkms →
  …); nothing in this repository can close it first.

## Checklist

| # | Item | State | Evidence | Next action |
|---|---|---|---|---|
| 1 | Every other issue of the milestone of #3721 closed or moved out | not met | The milestone is "Dev complete". On 2026-12-29 the forge counted 154 open and 215 closed issues in it, #3721 among the open ones. | Close or re-milestone each open issue of the milestone; re-audit when only #3721 remains. |
| 2 | VERSION bumped and a CHANGELOG fragment | not met | [VERSION](../../VERSION) reads `0.59.1-alpha`, a pre-release, and the newest released heading of [CHANGELOG.md](../../CHANGELOG.md) is the same version. There is no release-candidate entry; `changelog.d/` holds 134 fragments for the next release. | At the cut, set VERSION to the RC version and move the fragments and `[Unreleased]` under it (see [architecture.md](architecture.md#who-creates-a-tag) and [user.md](user.md)). |
| 3 | No consumer pin decreased | met | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod) are the same on the audited commit as at `v0.59.128-alpha` (`ddc2d40c54`), the last tag published before it. | Re-check at the cut: diff both go.mod files against the last published tag, not against the commit that last changed VERSION; no line may go down. |
| 4 | Upstream go-codec at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-codec v1.5.1-alpha`. | Needs a go-codec RC tag, then a bump lane. |
| 5 | Upstream go-enclave at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-enclave v0.13.6-alpha`, held at the version go-quicraft requires (#2991). | Needs a go-enclave RC tag, then a bump lane. |
| 6 | Upstream go-objstore at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-objstore v0.9.2-alpha`. | Needs a go-objstore RC tag, then a bump lane. |
| 7 | Upstream go-quicraft at an RC or public release | waits on a lower project | [go.mod](../../go.mod) and [sdk/go/go.mod](../../sdk/go/go.mod): `go-quicraft v1.0.36-alpha`. The major version is 1, but the tag is still a pre-release. | Needs a go-quicraft RC tag, then a bump lane. |
| 8 | Upstream go-truststrap at an RC or public release | waits on a lower project | [go.mod](../../go.mod), and [sdk/go/go.mod](../../sdk/go/go.mod) as an indirect requirement: `go-truststrap v0.7.1-alpha`. | Needs a go-truststrap RC tag, then a bump lane. |
| 9 | Compatibility policy acknowledged | met | [compatibility.md](compatibility.md) is normative and adopts [choices A to G](compatibility.md#owner-choices) as recommended; [CHANGELOG.md](../../CHANGELOG.md) links it. | None; re-check at the cut. |
| 10 | No lab addresses, fleet hostnames or owner paths in tracked files, by a gate | not met | The scan has not been run on this commit: `make check-public-releasable` found no pattern file and failed closed. `make release-alpha` requires that target, so a hand cut cannot skip it. In CI, `ci.yml`'s `preflight` runs it only when the secret `PUBLIC_RELEASE_PATTERNS` is set; without it the step prints a warning and passes. | Run `make check-public-releasable` with the pattern file present (see [user.md](user.md)) and fix every hit; then mark met. |
| 11 | No internal-only workflow files | not met | `.github/workflows/` holds 18 workflow files: 15 hosted, 1 hosted with a self-hosted option (`ci.yml`) and 2 with jobs that only a self-hosted runner can take (`code-review.yml`, `code-review-claude.yml`). See [Workflow files](#workflow-files). | See [Not met today](#not-met-today). |
| 12 | sdk/go tagged in lockstep with the root module | met | The published tags, read from the forge on 2026-12-29: each of the 232 root tags, `v0.59.132-alpha` the newest, has an `sdk/go` tag of the same version on the same commit, and no `sdk/go` tag is without a root tag. `make check-tag-lockstep` itself was not run, because the audited clone holds no tags. | Run `make check-tag-lockstep` in a clone with all tags before the first RC, and confirm after it that `sdk/go/v<version>` and `v<version>` name one commit. |

## Workflow files

Whether each job can run in a public repository that has none of the
project's own runners, read from the `runs-on` values.

| File | Class | Jobs and runners |
|---|---|---|
| `automerge.yml` | hosted | `restart-held`: `ubuntu-latest`. |
| `batch.yml` | hosted | `fuzz`, `race-full`, `soak`, `bench`: `ubuntu-latest`. |
| `ci-budget.yml` | hosted | `measure`, `report`: `ubuntu-latest`; `failure-issue` calls `failure-issue.yml`. |
| `ci.yml` | hosted, with a self-hosted option | See [ci.yml](#ciyml). |
| `code-review-claude.yml` | self-hosted only, for the review | `review-claude`: a self-hosted runner labelled `claude`, no hosted fallback. `wait`, `finish`: `ubuntu-latest`. |
| `code-review-on-ci.yml` | hosted | `rerun`: `ubuntu-latest`. |
| `code-review.yml` | self-hosted only, for the reviews | `review` (label `codex`) and `review-opencode` (label `qwen`): self-hosted, no hosted fallback. `review-status`, `queue`: `ubuntu-latest`. `supersede`, `scope`, `runner`, `gate`, `norunner`: `ubuntu-latest` on github.com, a self-hosted label on any other forge. |
| `codeql.yml` | hosted | `analyze`: `ubuntu-latest`; `failure-issue` calls `failure-issue.yml`. |
| `deps-bump.yml` | hosted | `bump`: `ubuntu-latest`. |
| `failure-issue.yml` | hosted | `issue`: `ubuntu-latest`; called by other workflows. |
| `nightly.yml` | hosted | `trivy`, `signal`: `ubuntu-latest`; `security` calls `scans.yml`, `failure-issue` calls `failure-issue.yml`. `signal` reports an error when the secret `AGENT_TOKEN` is not set. |
| `pr-closed.yml` | hosted | `cancel`: `ubuntu-latest`. |
| `release-lockstep.yml` | hosted | `lockstep`: `ubuntu-latest`. |
| `release-on-push.yml` | hosted | `tag`: `ubuntu-latest`. |
| `release.yml` | hosted | `validate`, `gate`, `gate-sweeps`, `gate-tags`, `coverage`, `coverage-merge`, `image`, `publish`: `ubuntu-latest`. |
| `scans.yml` | hosted | `security`, `security-issue`: `ubuntu-latest`. |
| `signatures.yml` | hosted | `signatures`: `ubuntu-latest`. |
| `toolchain-image.yml` | hosted | `publish`: `ubuntu-latest`; `failure-issue` calls `failure-issue.yml`. |

Why the self-hosted review jobs stay, as each file's `runs-on` comment gives
it: `review` needs the reviewer credential, which is mounted on that runner
alone; `review-opencode` needs the GPU host that serves its model;
`review-claude` needs the runner pool that has the review executor's socket.
All three run in the project's review path, not in the build or test path.

### ci.yml

`preflight` always runs on `ubuntu-latest` and picks the runners of the jobs
after it from the repository variable `CI_RUNNER_POOL`:

- `hosted`: every job whose runner `preflight` picks takes `ubuntu-latest`.
- `self-hosted` or `balanced`: a push to `main`, a pull request from this
  repository and a merge queue run may take self-hosted runners. A pull
  request from a fork, and every other event, still takes `ubuntu-latest`.
- unset, or any other value: on github.com `preflight` fails, so a public
  repository must set the variable.

| Jobs | Runner |
|---|---|
| `preflight`, `clusterproof-soak`, `deps-bump-dispatch`, `code-review-tests`, `gitleaks`, `queue-sweep`, `affected-audit` | `ubuntu-latest` |
| `integration-standalone-arm64` | `ubuntu-24.04-arm`, GitHub-hosted |
| `template-harness` | `ubuntu-latest` on github.com, a self-hosted label on any other forge |
| `toolchain`, `integration-image`, `publish`, `lint`, `lint-gates`, `lint-sweeps`, `image`, `soak`, `row`, `ci-gate` | `preflight`'s choice |
| `coverage`, `coverage-merge`, `test-clusterproof`, `coverage-fts`, `test-tags`, `fips` | `preflight`'s choice on a push to `main`, a pull request from this repository and a merge queue run; else `ubuntu-latest` |
| `integration-features`, `integration-cluster`, `integration-standalone` | `preflight`'s choice on a merge queue run; else `ubuntu-latest` |
| `test-typescript`, `signatures` | `preflight`'s choice on a merge queue run when `CI_QUEUE_RUNNER_LABEL` is `merge-queue`; else `ubuntu-latest` |
| `failure-issue` | calls `failure-issue.yml` |

The self-hosted option is there for capacity: `balanced` shares a run's jobs
between the hosted and the self-hosted runners by their load. No job of the
file needs it, since each one has a hosted runner under `hosted`.

## Gate results

Run on 2026-12-29 on `4345e6e3f4`.

| Target | Exit code | Result |
|---|---|---|
| `make check-public-releasable` | 2 | FAIL, fail-closed: no pattern file readable, so no rule was loaded. Not a finding against the tree; the scan did not run. |
| `make check-publication-bound` | 0 | ok: scanned 445 of 445 files under `docs/*/`; all publishable. |
| `make licence-check` | 2 | FAIL, 4 findings, each a shipped module whose licence is not in [docs/licence-allowlist](../licence-allowlist): go-objstore v0.9.2-alpha, go-qrdb v0.59.1-alpha and its `sdk/go` v0.59.1-alpha (AGPL-3.0), and `modernc.org/sqlite` v1.64.0 (`blessing`). |
| `make check-tag-lockstep` | 2 | FAIL: the clone holds no root version tag, so there was nothing to compare. Not a finding against the tags. |
| `make check-version-reconciled` | 0 | ok: VERSION and the newest CHANGELOG heading both name `0.59.1-alpha`; no tag was supplied. |
| `make check-changelog-fragments` | 0 | ok: 134 fragments well formed. |
| `make fmt-check` | 0 | ok. |

## Not met today

Items 1, 2, 10 and 11 need work here; items 4 to 8 wait on RC tags of the
lower projects, in dependency order.

- **Item 10:** run the scan with the pattern file on the release commit.
- **Item 11, `code-review.yml`:** give `review` and `review-opencode` a path
  that needs no self-hosted runner, or take the file out of the public
  repository.
- **Item 11, `code-review-claude.yml`:** the same for `review-claude`.
- **Item 11, `ci.yml`:** no file change is needed for a hosted run; the
  public repository must set `CI_RUNNER_POOL` to `hosted`. The other 15 files
  need no runner change.
- **Publishing an RC, outside the 12 items:** no release path accepts an RC
  version today. The first one is to be `1.0.0-rc.1`
  ([compatibility.md](compatibility.md#owner-choices)), but `make
  changelog-assemble` takes a bare `-rc` suffix and refuses `1.0.0-rc.1`
  before it writes VERSION or CHANGELOG, `make release-alpha` refuses a
  version that does not end in `-alpha`, `release-on-push.yml` tags only
  `-alpha` versions, and the `validate` job of `release.yml` accepts only
  `vX.Y.Z` and `vX.Y.Z-alpha`. The RC needs changelog preparation and a path
  that accept it, with the steps in [user.md](user.md), before the cut.
- **Licences, outside the 12 items:** `make licence-check` fails on `main`.
  Each finding needs another dependency or an owner-approved exception in
  [docs/licence-allowlist](../licence-allowlist).
- **linux/arm64, outside the 12 items:** no integration run on an arm64 host
  is recorded here yet; one is due once before the RC
  ([engineering.md](engineering.md#linuxarm64-before-the-rc)).
