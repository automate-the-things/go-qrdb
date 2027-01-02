# Release — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-27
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

The composition seams a release exposes to upstream composers (go-xkms,
go-quicbaas) are inventoried in [extension-seams.md](extension-seams.md). How far the
tree is from the first public release is in
[readiness.md](readiness.md).

## What a release is

A release is one version, published as a set of tags that all point at the
same commit:

| Tag | Module |
|---|---|
| `vX.Y.Z-alpha` | `github.com/jeremyhahn/go-qrdb` |
| `sdk/go/vX.Y.Z-alpha` | `github.com/jeremyhahn/go-qrdb/sdk/go` |
| `sdk/go/gorm/conformance/vX.Y.Z-alpha` | `github.com/jeremyhahn/go-qrdb/sdk/go/gorm/conformance` |

The nested modules are discovered from the tree (`scripts/lockstep-modules.sh`)
and declared in `lockstep-baseline`, so a new module under `sdk/` joins the set
without a list being edited in two places.

**Version equality is the compatibility statement.** A consumer that pins
`go-qrdb@v0.22.0-alpha` and `sdk/go@v0.22.0-alpha` gets modules built and
tested together. A release whose tags point at different commits, or that
lacks one of them, is *skewed*. `go get` can resolve a skewed release, and
once a consumer has recorded it in `go.sum` nobody can take it back.

This equality is about module tags: which `go-qrdb` and `sdk/go` versions a consumer builds together. Whether two running `qrdbd` releases may share one cluster during an upgrade is a different rule, the adjacency rule of [rolling upgrades](../rolling-upgrades/engineering.md#adjacent-releases), and every node-to-node channel refuses a release outside it with a typed error.

## Who creates a tag

**The project agent, by hand, with `make release-alpha`**, any time CI is
green on `main`, and
**`.github/workflows/release-on-push.yml`, on every push to `main` whose CI
run succeeded** (see [Release on push](#release-on-push)). There is no release bot and no
bot secret; release-on-push.yml uses the run's own token, and no other
workflow creates a tag. The hand path:

```
 release PR (VERSION + CHANGELOG)  ──review──▶  main  ──CI green──▶
                                                                    │
                                          operator runs, by hand,
                                          make release-alpha VERSION=vX.Y.Z-alpha
                                                                    │
                   one atomic push of every tag ◀──────────────────┘
                   (lockstep audit, CHANGELOG check, standalone-resolution
                    and duplicate-tag checks already ran; signed tags)
                                                                    │
                                                                    ▼
                               the tag push triggers the Release workflow
                               (validate and gates → image → publish; see below)
```

1. **VERSION is authoritative.** The release is the version the merged
   `VERSION` file names. A release is therefore reviewed like any other change,
   as a commit that bumps `VERSION` and adds the matching `CHANGELOG.md`
   section, before anything is published.
2. **`make release-alpha` never writes VERSION.** It tags the merged bump and
   creates no commit. It refuses, before creating any tag, when
   `VERSION` on `HEAD` does not already name the requested release ("merge the
   VERSION/CHANGELOG bump first"), when `HEAD` is unsigned, and when `HEAD` is
   not exactly the commit the remote's `main` holds (that last check follows
   a fetch of the tags).
3. **One atomic push of the tags.** The recipe audits the tags it has just
   created for lockstep, then pushes every tag in a single `git push --atomic`.
   The branch is not pushed: the release commit is already on `main`. The server
   applies all of the tags or none of them, so a skewed set cannot be
   half-published.
4. **The operator signs as themselves.** Every tag is created and signed
   through `AGENT_GIT`, the same identity and SSH key that sign the
   operator's commits. There is no separate credential to
   provision or protect: the write access that already lets an agent push a
   reviewed commit to `main` is the write access that lets it tag one.

## What the Release workflow does

`.github/workflows/release.yml` triggers on `push: tags: ["v*"]` — the root
tag only, since the lockstep tags (`sdk/go/v*`, `sdk/go/gorm/conformance/v*`)
do not themselves start with `v` — and on `workflow_dispatch:` with no
inputs, which release-on-push.yml uses for the tag it pushed; a dispatch on
a ref that is not a tag fails `validate`. It creates no tag; it
validates the tags just pushed and, once they pass, publishes the GitHub
release with its notes and assets, and the image
(`ghcr.io/<repository owner>/go-qrdb:<version>`, the owner from
`github.repository_owner`, lower-cased):

1. **`validate`** checks the tag against what the server now holds: it is a
   well-formed `vX.Y.Z` or `vX.Y.Z-alpha`, its commit is on `main`, and
   `VERSION` and the newest released `CHANGELOG.md` section agree with it
   (`scripts/check-version-reconciled.sh`; an `-alpha` tag may be above them).
   It then fetches and audits the lockstep tags, up to ten times three seconds
   apart: the atomic push applies every tag together, but a fetch on another
   connection may not see all of them at once.
2. **The gates** re-run the functional checks on the tagged tree: `gate`
   (gofmt, vet, golangci-lint, the build), `gate-sweeps` (`make vet-tags`,
   `make secure-analyzer`), `gate-tags` (`make test-tags`), and `coverage`
   with `coverage-merge` (the unit suites under race, and the repo-wide
   coverage gate).
3. **`image`** needs `validate` and every gate. It builds the release image
   (`make docker-build-release`), checks its history and configuration, writes
   its SBOM (`make sbom-image`), and pushes it.
4. **`publish`** needs every job above. It builds the assets
   (`make release-assets`), takes the matching `CHANGELOG.md` section as the
   notes, or the commits since the previous release tag when there is none,
   creates the release (a pre-release for an `-alpha` tag) and attaches every
   file in `dist/`. The assets are built first, so a build failure creates no
   release; the image is already pushed by then.

## Release on push

`.github/workflows/release-on-push.yml` cuts one `-alpha` tag per green push
to `main` and hands it to the Release workflow:

1. It runs on `workflow_run` of the `CI` workflow (`types: [completed]`,
   `branches: [main]`), and its one job proceeds only when that run's
   `conclusion` is `success` and its `event` is `push`. A failed CI run, or a
   CI run for a pull request, publishes nothing.
2. It checks out the run's `head_sha`, the commit CI passed, with full
   history and every tag. If a `v*` tag already names that commit, it creates
   none: a commit is not tagged twice. A hand `release-alpha` cut ends the run
   there, because that push started the Release workflow itself. A tag whose
   tagger is `github-actions[bot]` is one this workflow pushed; the run skips
   steps 3 and 4 and takes that tag to step 5.
3. The version is the highest `v*` tag
   (`git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname | head -1`,
   so `v0.60.0` sorts above `v0.60.0-alpha` and `v0.59.10` above `v0.59.9`)
   with PATCH bumped and `-alpha` appended. `VERSION` at the commit is the
   floor: when it names a higher X.Y.Z, the tag is that version's `-alpha`,
   because `validate` refuses a tag below VERSION. A version therefore never
   goes below the last tag. There is no `+metadata` form: Go module
   versions carry none.
4. It creates the root tag and one tag per lockstep module
   (`scripts/lockstep-modules.sh`: `sdk/go/<tag>`,
   `sdk/go/gorm/conformance/<tag>`), annotated, by `github-actions[bot]`, on
   that commit; runs `scripts/check-tag-lockstep.sh`; and pushes them in one
   `git push --atomic`, without force. A tag the remote already holds fails
   the whole push; no tag is ever moved.
5. It runs `gh workflow run release.yml --ref <tag>`: a tag pushed with the
   workflow token starts no workflow by itself. It dispatches nothing when a
   Release run for the tag is queued or in progress, or the tag has a release.
   A failed call is tried up to five times, 20 seconds apart, with the same
   check before each try, so a call that failed after GitHub accepted it does
   not start a second Release run. When a check cannot be read it dispatches
   nothing and tries again; a run that ends with neither a release nor a
   dispatched run fails. The job's permissions are `contents: write` (the
   tags) and `actions: write` (the dispatch).

A re-run therefore finishes what the first run left: for a tag that was pushed
but not dispatched, or whose Release run ended without a release, it dispatches
the Release workflow for that same tag. It creates no tag and moves none.

`concurrency: {group: release-on-push, cancel-in-progress: false}` runs one
at a time and cancels none in progress, so two pushes never choose one
version; a run still pending when a newer push's run arrives is replaced by
it, and the newer commit's tag covers both.

## Release artifacts

A release carries the binaries, `SHA256SUMS`, a server tarball per platform, the
TypeScript SDK package, an SBOM of each of those files, of each Go module and of
the container image, and a `.sha256` beside each file but `SHA256SUMS`.
`make release-assets` builds that set and checks that `dist/` holds exactly it
([cli.md](cli.md#make-release-assets)).

One Makefile path builds every published binary. `make release-artifacts`
runs it for each platform in `RELEASE_PLATFORMS` (`linux/amd64 linux/arm64`)
into a clean `dist/`, then writes `dist/SHA256SUMS`; `make release-cross
PLATFORM=<goos>/<goarch>` runs it for one platform. Per platform it builds
qrdbd and the headless qrdb CLI twice:

```
 GOOS/GOARCH from the platform, CGO_ENABLED=0, -trimpath, -buildvcs=false,
 the default feature tags + gms_pure_go, the version stamp (-X main.version/gitCommit/buildDate)
        │
        ├── GOFIPS140=off      ──▶  dist/<binary>-<VERSION>-<goos>-<goarch>
        └── GOFIPS140=v1.26.0  ──▶  dist/<binary>-<VERSION>-<goos>-<goarch>-fips
```

- **No cgo, so no cross toolchain.** Under the release tags nothing under
  `cmd/` or `pkg/` imports `"C"`; the CUDA backend in `pkg/vector/gpu` builds
  only with the `gpu` tag, which the release does not set. The one cgo dependency of qrdbd and qrdb is go-mysql-server's MySQL
  `REGEXP` engine, which links the system ICU libraries, so a native
  `make build-server` binary needs that ICU version on the host. The release
  builds add go-mysql-server's `gms_pure_go` tag, which swaps that engine for
  Go's `regexp` (RE2 syntax). That makes linux/arm64 a plain `go build` and
  every artifact a static binary. It is also the one behaviour a release
  binary does not share with a native build: `REGEXP`, `RLIKE` and the
  `REGEXP_*` functions take RE2 patterns, so backreferences and lookaround
  are refused. The Wails desktop client also needs cgo and is not a release
  artifact.
- **FIPS is a build-time choice.** `GOFIPS140` selects the module, and
  `RELEASE_FIPS_MODULE` pins it for the `-fips` artifact:
  Built on the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its approved mode.
  The full-tier `fips` job tests that module and `latest`. The plain build
  sets `GOFIPS140=off` explicitly, so the caller's environment cannot turn it
  into a second FIPS binary. The enforcement level stays the operator's
  `GODEBUG` ([barrier-seal/architecture.md](../barrier-seal/architecture.md#fips-140-3-mode)).
- **Reproducible builds.** No stamp comes from the clock: `BUILD_DATE` and
  every server tarball entry's mtime are `SOURCE_DATE_EPOCH`, by default the
  commit's time, `gitCommit` is the full hash (a short one's length depends
  on the clone), and `-buildvcs=false` keeps the checkout's state out of the
  binary. An SBOM's timestamp is that time too, and it lists what was built or
  resolved, never where. Two builds of one commit with one toolchain therefore
  give the same assets, SBOMs included, and `make repro-compare` names every
  file in which two builds differ or which holds its builder's path, home,
  user or host name ([cli.md](cli.md)). `release.yml` builds the assets twice,
  on two runners, and publishes the first build only when that comparison
  passes. The image's SBOM is the exception: the job that builds the image
  writes it once and both builds carry that file, so the comparison says
  nothing about the image.
- **Integrity is `SHA256SUMS`,** over every binary, attached with them. The
  release carries no separate signature; the tag is the provenance of the
  tree the binaries were built from: signed by the operator for a
  `release-alpha` cut, annotated by `github-actions[bot]` after a green CI
  run for a release-on-push cut.
- **Every artifact is checked before it publishes.** `make
  check-release-artifacts` runs last in both `release-artifacts` and
  `release-cross`: each binary x platform x variant exists, its recorded
  `GOOS`/`GOARCH` (`go version -m`) and ELF machine match its name, it was
  built with `CGO_ENABLED=0`, `-trimpath` and every release tag and records no VCS state, the `-fips`
  variant records `GOFIPS140=v1.26.0-cd900eea`, the pin the script holds as
  its own literal, and the plain one none or `off`, and (for
  `release-artifacts`) `SHA256SUMS` lists exactly the artifacts and verifies.
  It reports every finding and refuses a goos other than `linux` and a goarch it
  has no ELF machine for, so CI's `release-cross` step and `release.yml` fail on
  a mislabelled binary.
- **CI covers arm64 before the tag.** In the full tier the `image` job runs
  `make release-cross PLATFORM=linux/arm64`, so a change that breaks the arm64
  build, plain or FIPS, fails there, and `integration-standalone-arm64` runs the
  standalone integration suites on a hosted arm64 runner. A run that skips
  `image` because the same tree already passed ([CI tiers](#ci-tiers)) does not
  repeat the cross-build; the nightly run always makes it.

The workflow does not build a consumer program against the published tags:
the integration suites already exercise every SDK and API surface.

## Defence in depth

The **Release Lockstep** workflow audits every tag push and every push to
`main`. It catches what `release-alpha`'s own pre-flight cannot see: a tag
that is deleted or moved after the fact. It runs on pull requests too, in one
concurrency group per ref, whose
`cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}` spares `main`:
it publishes nothing, so a superseded audit is safe to cancel, and a tag push
is its own ref, so it supersedes only a re-push of the same tag. `release.yml`,
which publishes, has no such group.

## CI tiers

"CI green" above means `ci-gate` on the commit's push to `main`. That run is the
full tier, unless `preflight` finds that a merge-queue run already passed the
same commit, or that the push changes documentation only. A pull request runs
the full tier only with the `ci:full` label. A draft pull request runs no CI.

A pull request under the merge queue
leaves most of these jobs to the queue's own run (#3044):

| Event | Suite | Jobs that run |
|---|---|---|
| `pull_request`, merge queue on, no `ci:full` | short | `preflight`, `toolchain`, `lint` (with `make fmt-check`), `coverage` (the unit tests of the touched packages and their importers), `image` (the build), `gitleaks`, `signatures`, `row`, `code-review-tests`; `test-typescript` when the SDK changed and `clusterproof-soak` when the cluster proof's own files changed |
| `pull_request` with `ci:full` | full | every job but `soak`, `clusterproof-soak` (unless the cluster proof's own files changed) and `publish`; the integration jobs only when a changed file matches `INTEGRATION_PATTERN` |
| `pull_request`, merge queue off, no `ci:full` | PR, web and code tiers | every job but the full, nightly and publish ones |
| `merge_group` | full | every job but `row`, `soak`, `clusterproof-soak` and `publish`, on every package |
| push to `main` | full | as `merge_group`, plus `publish`; the test jobs skip when a green `merge_group` run proved the same commit |
| schedule, `workflow_dispatch` on `main` | nightly | the full tier, `soak` and `clusterproof-soak` |

The jobs a short run leaves to the queue are `lint-gates`, `lint-sweeps`,
`integration-image`, `coverage-merge`, `test-clusterproof`, `coverage-fts`,
`test-tags`, `integration-cluster` and `template-harness`. `ci-gate` names
them in `queue_runs` and accepts their skip on a short run alone;
`test/buildgates/ci_pr_gate_test.go` holds that list and the jobs' `if:`
equal. A short run is never the proof that lets a `merge_group` run skip its
fast jobs; a `ci:full` run of the same tree may be. The tiers below say which
jobs a run selects before that rule:

| Tier | When | Jobs |
|---|---|---|
| Every run | every event | `preflight`, `lint`, `gitleaks`, `signatures`, `ci-gate`; `row` on a pull request; `toolchain` (the toolchain image), `lint-gates` and `code-review-tests`, except on a docs-only push to `main` |
| Code | not a docs-only or web-only change | `integration-image`, `image` (the build; the linux/arm64 release cross-build on the full tier only), `lint-sweeps`, the unit suites `coverage`, `coverage-merge`, `coverage-fts`, `test-clusterproof` and `test-tags`, and `integration-cluster`; `template-harness`, which a web-only change runs too |
| TypeScript | the change touches the TypeScript SDK component, or every component | `test-typescript` |
| Full | a push to `main`, a merge-queue run, the schedule, a dispatch on `main`, or a pull request labelled `ci:full` | the code tier plus `integration-features`, `integration-standalone`, `integration-standalone-arm64` and `fips` |
| Nightly | the 04:00 UTC schedule, or a dispatch | `soak` and `clusterproof-soak`; the latter also runs on a pull request that `preflight` marks as touching the cluster proof |

`preflight` decides which jobs a change needs. It can narrow a run further when
no changed path reaches the code or the integration suites. It also lets a run
skip what already passed:

- A push to `main` whose commit has a green merge-queue run skips the image,
  lint, test and integration jobs.
- A merge-queue run whose tree the pull request's own run passed skips the lint,
  code and TypeScript jobs, but still builds the images and runs
  `integration-features`, `integration-standalone`,
  `integration-standalone-arm64` and `fips`.

The nightly run skips nothing on such a proof. A push to `main` that builds the
toolchain image also runs `publish`, which pushes the toolchain and integration
images.

`ci-gate` is the one check that decides the run: it needs the jobs above and
fails when one that should have run did not succeed.
`integration-standalone-arm64`
is the exception: `ci-gate` does not need it, so its failure does not fail `ci-gate`.

`ci.yml` cancels a superseded pull-request run. It never cancels a push to
`main` or a scheduled run, so every merge keeps a completed run for release on
push to read. In a merge-queue run, `queue-sweep` cancels the older merge-queue
runs whose queue entry is gone or rebuilt, except one whose `ci-gate` has
already passed.

The unit suites are one coverage gate split into legs: each `coverage` leg runs
`make coverage-leg` for one name in the Makefile's `COVER_LEGS`, and
`coverage-merge` applies the gate to the merged profile. `fips` runs the unit
suites under the FIPS 140-3 module in the five shards of `FIPS_LEGS`, on the
release's pinned `v1.26.0` and on `latest`
([barrier-seal/engineering.md](../barrier-seal/engineering.md#the-fips-140-3-job)). The gates that hold
`ci.yml` to this shape are in `test/buildgates/`.

## Rejected alternatives

- **A version input on a dispatch trigger.** Rejected because `VERSION` would
  then be derived from the input, and a release would bypass the review of
  the VERSION and CHANGELOG commit.
- **A tag-push trigger that cuts the REST of the lockstep set** on seeing the
  root tag. Rejected because the first tag would already be published before
  the workflow ran, which is exactly the skew `release-alpha`'s single atomic
  push exists to prevent. The tag-push trigger this repository uses instead
  only validates a set `release-alpha` already published together.

## Release kinds

This repository cuts alpha releases (`vX.Y.Z-alpha`), by hand or on push. The
Release workflow also accepts a plain `vX.Y.Z` tag; neither tagging path creates
one.
