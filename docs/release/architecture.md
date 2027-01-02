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
tree is from the first public release, item by item against the checklist
of SPEC row `release-readiness` (#566), is recorded in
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
green on `main` (handbook release-versioning.md §1a, the "Alpha" row), and
**`.github/workflows/release-on-push.yml`, on every push to `main` whose CI
run succeeded** (owner ruling 2123, #2815; see
[Release on push](#release-on-push) below). There is no release bot and no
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
                               (validate → gate → publish; see below)
```

1. **VERSION is authoritative.** The release is the version the merged
   `VERSION` file names. A release is therefore reviewed like any other change,
   as a commit that bumps `VERSION` and adds the matching `CHANGELOG.md`
   section, before anything is published.
2. **`make release-alpha` never writes VERSION.** It tags the merged bump and
   creates no commit. It refuses, before fetching or writing anything, when
   `VERSION` on `HEAD` does not already name the requested release ("merge the
   VERSION/CHANGELOG bump first"), when `HEAD` is unsigned, and when `HEAD` is
   not exactly the commit the remote's `main` holds.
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
a ref that is not a tag fails `validate`. It does not create anything; it
validates what was just published and, once validated, publishes the
release notes, the release binaries and the image
(`ghcr.io/<repository owner>/go-qrdb:<version>`, the owner from
`github.repository_owner`, lower-cased):

1. **`validate`** — re-derives the facts `release-alpha` already checked
   locally, against what the server now holds: the tag is a well-formed
   semver (optionally `-alpha`), `VERSION` at the tagged commit is byte-equal
   to it, and `CHANGELOG.md`'s newest released section names it too
   (`scripts/check-version-reconciled.sh`). It then fetches and audits the
   lockstep tags with a bounded retry: the atomic push makes the server apply
   every tag together, but says nothing about how soon a *fetch* on a
   different connection observes all of them.
2. **`gate`** — re-runs the functional build/lint/test signal from ci.yml's
   `lint`, `image` and unit-suite jobs (lint, build and the unit suites) against the exact tagged tree. It does not
   repeat every ci.yml step: `release-alpha` refuses to tag anything but the
   commit `main`'s own `ci-gate` already verified clean, so re-running a
   guard's self-test or a whole-tree scan against the same tree would answer
   a question that cannot have changed. What is worth re-running is the
   functional result — a checkout resolving the wrong object, a toolchain
   mismatch on this runner, a race the first run got lucky on.
3. **`publish`** — needs both of the above green, then builds the release
   artifacts (`make release-artifacts`, below), lifts the matching
   `## [X.Y.Z]` section out of `CHANGELOG.md`, publishes it as this tag's
   release notes through the forge's own releases API, and attaches every
   artifact to that release through the release's own `upload_url`. The
   artifacts are built first, so a build failure publishes nothing.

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
   goes below the last tag, and an `-alpha` tag above VERSION is what
   release-versioning.md §1a allows. There is no `+metadata` form: Go module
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
  `GODEBUG` ([seal/fips140-mode.md](../seal/fips140-mode.md)).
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
  its own literal, and the plain one none, and (for
  `release-artifacts`) `SHA256SUMS` lists exactly the artifacts and verifies.
  It reports every finding and refuses a goarch it has no ELF machine for, so
  CI's full tier and `release.yml` fail on a mislabelled binary.
- **CI cross-builds arm64 in the full tier.** On a push to `main`, a
  `workflow_dispatch` on `main` or a non-draft pull request, the `image` job runs
  `make release-cross PLATFORM=linux/arm64` in the toolchain image beside its
  native build, so a change that breaks the arm64 build, plain or FIPS, fails
  before the tag; a docs-only pull request runs no `image` job. Nothing runs on arm64 in CI: the
  arm64 integration run is a separate, pre-RC step.
- **The integration image is scanned in the full tier.** On a push to `main`,
  a `workflow_dispatch` on `main` or a non-draft pull request, the `image` job runs
  `make trivy-image` over the `integration` image after its stages, with
  `--ignore-unfixed` and the module cache (`/gomodcache`) skipped (handbook
  `devops.md` §8), so a fixable vulnerability fails before the tag.
- **The console comes from a pinned, signed release.** A build with the
  `webui` tag embeds the bundle that `scripts/console-pins.sh` names: one
  version, one artifact digest, one archive checksum and one signer.
  `make fetch-console` is the one step that uses the network. It checks the
  digest, then the checksum, then the signature, all before anything is
  unpacked. `make stage-console` checks the checksum again and unpacks, and
  every make target that builds the server with the `webui` tag
  (`build-server-webui`, and `build-server`, `release-cross` and
  `release-artifacts` when the tag is asked for) stages before it compiles, so
  a bundle of unknown origin in `cmd/qrdbd/webui_dist/` is removed and not embedded. Each of
  them holds one lock of the checkout, `flock(1)` on `cmd/qrdbd/`, from before the
  staging until its last compile ends, and `make fetch-console` holds the same
  lock: of two at the same time the second waits, and neither changes what the
  other embeds. Without `flock` both are refused. A failed check
  leaves that directory empty, and a `webui` build with nothing staged does
  not compile. No console release is pinned yet (`CONSOLE_VERSION=none`), so
  the release binaries have no console.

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

"CI green" above means `ci-gate` on the commit's **push to `main`**, which
always runs the full tier. CI runs in five tiers; a docs-only pull request
skips the web and code tiers, a web-only pull request skips the code tier,
and the nightly tier carries the soak. A pull request under the merge queue
also leaves most of these jobs to the queue's own run (#3044):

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
| PR | every run | `preflight` (the changed-file diff, then the architecture gates), `docker-build` (the devcontainer images), `lint` (`make lint`, then `make deps-check`), `lint-gates` (`make lint-gates`), `code-review-tests` (code-review.yml's template tests, beside `docker-build`), `ci-gate` |
| Web | every run but a docs-only pull request | `test-typescript` (the TypeScript SDK and the desktop frontend) |
| Code | every run but a docs-only or a web-only pull request | `image` (the build), the unit-suite jobs `coverage` (`make coverage-leg`, a matrix over `COVER_LEGS`) and `coverage-merge` (`make coverage-merge`, the repo-wide gate), `test-clusterproof`, `coverage-fts`, `test-tags`, `integration-cluster` (the multi-node suites `clustering` and `cluster-verification`, three self-spawned nodes forming a Raft cluster, #1749) |
| Full | every event but a `workflow_dispatch` off main: a push to `main`, the schedule, and every non-draft pull request that is neither docs-only nor web-only (ci-template v1.41, ruling 742 (2)) | the PR, web and code tiers, plus the linux/arm64 release cross-build (plain and FIPS), security and the trivy image scan in `image`, `integration-standalone`, `integration-features` (six shards of the features `integration-cluster` does not run) and `fips` (the whole unit suite under FIPS 140-3, as six parallel shards) |
| Nightly | `workflow_dispatch` | the full tier, plus `soak` and `clusterproof-soak` |

ci.yml evaluates the full tier's event condition once, into its
`CI_FULL_TIER` environment variable, which the steps it gates read; a
job-level `if:` cannot read the environment, so each full-tier job repeats
the expression, together with the code tier's condition, so a docs-only or
web-only pull request skips the full jobs too. `ci-gate`'s `FULL_TIER` is
`CI_FULL_TIER` except on a docs-only or web-only pull request, where it is
`false`. The nightly tier's condition is a scheduled run or a
`workflow_dispatch`, and ci.yml carries one nightly `schedule:` (cron
`0 4 * * *`, 04:00 UTC every night): `soak` loops the `clustering` integration suite, a fresh
stack each iteration, for 30 minutes and fails on the first red iteration.
`clusterproof-soak` (#1619) runs the cluster proof itself: it builds the
release image, boots three nodes from it on the runner
(`make cluster-proof-ci`), soaks them under the nemesis for 30 minutes,
checks the evidence bundle and keeps it as the `clusterproof-bundle`
artifact ([cluster-verification/user.md](../cluster-verification/user.md)).

`ci-gate` is the one required check in every tier. It fails on any result
other than `success`, with three exceptions: a job tagged `full` that was
skipped because the run did not select the full tier, a job tagged
`nightly` that was skipped because the run was not a dispatch, and a job
tagged `code` that was skipped because the `preflight` job said the pull request
is docs-only or web-only (its DOCS_ONLY or WEB_ONLY is `true`), and a job
tagged `web` that was skipped on a docs-only pull request. A short pull request
run (#3044) adds the jobs `queue_runs` names. In a run that
selected the tier a skipped job fails it, and an unreadable DOCS_ONLY or
WEB_ONLY fails the gate. The pull-request trigger has no
`labeled` type, because a label-triggered run would cancel the PR's run in
progress, so adding `ci:full` starts nothing by
itself: it takes effect on the PR's next push or update-branch.

Every workflow's jobs but code review's (which keep their self-hosted review
hosts) run, for every event, on a standard GitHub-hosted `ubuntu-latest`
runner. A job may run self-hosted
only with a `# self-hosted: <reason>` comment on its `runs-on` line naming
the hardware it needs or the measured hosted limit it exceeds, and no ci.yml
job does; larger hosted runners are not used. The runner: 4 vCPU, 16 GB of memory, about 14 GB of
free disk and a 6-hour job limit, a fresh machine per job with no state from
the last. Every job's limit is at most 350 minutes,
under the runner's 360, and is planned at four times the job's time measured
on the self-hosted fleet (run 76127), so a leg sized for a 4-vCPU runner has
room on a slow one; a job whose four-times estimate passed 150 minutes was
sharded until none does. `test/buildgates/ci_runners_test.go` holds every
`runs-on`, the limits and the absence of the removed self-hosted machinery.

The full-tier jobs wait on the image build, not on the checks:
`integration-standalone`, `integration-features` and `integration-cluster`
each need `docker-build`, which builds the devcontainer images and hands them
on as run artifacts, and `preflight`, not `test-typescript` (Tenant 15:39Z
order, 2026-12-02), which `ci-gate` still needs. They run beside `lint`, `lint-gates`,
`image` and the unit-suite jobs, which need `docker-build` too and run, side
by side in those images, the lint stages and `make deps-check` (`lint`), the
repository gates (`lint-gates`), the build and, in the full tier, the arm64
cross-build and the security stages (`image`), and the unit suites
(`coverage`'s legs, `test-clusterproof`, `coverage-fts`, `test-tags`),
so the long legs wait for none of them. A full-tier run
whose `lint`, `lint-gates`, `image` or unit-suite job fails still runs the
legs, and `ci-gate`, which needs every job, fails on that result; a run whose
`docker-build` or `preflight` fails reports the legs
`skipped`, which `ci-gate` fails as well.

The stages are separate jobs, not the ci-template's one image job, because
together they outlast any one job's limit: `lint` took most of an hour while
it carried `make lint-sweeps`, and the unit suites ran in series in `image`
before each suite became its own job. As separate jobs they run
concurrently, each under a limit sized to its own stage, and the run waits on
the longest rather than on their sum.

`make coverage` stays one repo-wide gate, run as legs and a merge. Measured
at 84.8 minutes on the fleet, it would plan at about 340 on a hosted runner,
so the `coverage` job is a matrix over the Makefile's `COVER_LEGS`, the same
seventeen `UNIT_LEGS` the unit suites partition into: each leg runs `make coverage-leg
COVER_LEG=<leg>` under a 180-minute limit and uploads its profile as the
artifact `coverage-leg-<leg>`. `coverage-merge` needs every leg, downloads
the profiles into `coverage/` and runs `make coverage-merge`, which merges
them and applies `COVER_MIN` and the baseline ratchet to the one merged
profile, exactly as `make coverage` does to its own.
The coverage legs `sdk-transport` and `sdk` run `sdk/go` under `-race`; the
former `test-sdk` job ran the same packages again and was dropped (#1902; the
`fips` shards run every one of them too),
its one unique step, `make test-objstore-cloud`, moved into `test-tags`.
`test/buildgates/coverage_legs_test.go`
fails when a matrix is not its Makefile list, a coverage leg uploads no
profile, or the merge job does not read every leg.

Every job that runs a stage in an image (`lint`, `lint-gates`, `image`, the
unit-suite jobs `coverage`, `test-clusterproof`, `coverage-fts` and
`test-tags`, `fips`, the `integration-features` legs and `soak`) takes it
from `docker-build`, which builds each image once per run and uploads it as
the artifact `toolchain-image` or `it-image` with its image ID as a job
output. A consumer frees the runner's disk, downloads the artifact and loads
it with `scripts/ci-image.sh load`, which refuses an image whose ID is not
the one `docker-build` recorded, then runs its stages on that image; it never
builds one or reaches a registry, so a fork's pull request runs the same path
with no credential. On a push to `main` alone (the workflow env
`CI_PUBLISH`) `docker-build` also pushes both images to `ghcr.io` under the
repository owner with the run's own token, by content hash, and outputs
their `@sha256:` digests (`toolchain_ref`, `it_ref`) for the record; no
other job logs in or pulls. `soak` runs on a dispatch or the nightly
schedule and loads the artifact like every other consumer.
`test/buildgates/ci_image_digest_test.go` names every consumer above, holds
each to the load and every registry step to a push to `main`
(engineering.md, "The CI image").

`fips` needs `docker-build` alone and runs in the toolchain image: it builds
every package with `GOFIPS140=v1.26.0`, the release's pin, and with
`latest`, and on each runs the tests of every package of
both modules under `GODEBUG=fips140=only`, so a primitive outside the FIPS
140-3 boundary reached by any test fails it, and `ci-gate` fails with it
([seal/fips140-mode.md](../seal/fips140-mode.md)). The scope is the whole
unit suite, without `-race` (ci-template v1.80: the coverage legs already run
every package under race); it is sharded, never narrowed (Tenant 12:55Z
review of #1902). It is a full-tier job.

`fips` is a matrix of five parallel shards on each of the two modules, ten
legs, each under a 120-minute limit.
Each shard runs `make test-fips-leg FIPS_LEG=<shard>`; the Makefile's
`FIPS_LEGS` (`make -s print-fips-legs`; the shard `make -s print-fips-build-leg` prints (`shard-1`) also builds every package against the FIPS module (`go build ./...`) before its tests) is the one list of them, and
`make -s print-fips-leg-packages` deals every package of `make test` and
`make test-sdk` over them by measured time (docs/seal/fips140-mode.md,
"Scope").
`test/buildgates/fips_legs_test.go` fails when the shards' union is not both
suites or misses a unit leg's package, a package or split leg is in two
shards, a split package lacks one of its split legs, a shard is empty, the matrix is not `FIPS_LEGS` on both modules, the step runs `-race`, or a shard lacks
its own limit, exceeds 350 minutes, or has a per-package budget other than its
limit less 5 minutes. `ci-gate` needs
`fips`, whose result is every leg's: one failed leg fails it.

`make lint-gates` is its own `lint-gates` job, in
parallel with the `lint` job's `make lint` rather than a step after it, so
the PR tier's lint wall time is the longer of the two and not their sum. It
runs on every run and holds `make vet` over the default tag set and the
secure analyzer's self-test (`test-secure-analyzer`). Within the `lint` job,
one step depends on the trigger: `make gosec` runs on the PR tier alone,
since the full tier's `make security` in `image` runs it already.
`make lint-sweeps`, `make vet-tags` and
`make secure-analyzer` over every `SUPPORTED_TAG_SETS` combination, is the
longest stage (about 45 minutes), so the `lint` job runs it on `ci.yml`'s
nightly `schedule:` event alone, cron `0 4 * * *` (04:00 UTC every night),
never on a pull request, a push or a dispatch.
Every job carries a `timeout-minutes` of at most 350, sized from four times
its measured fleet time (5 for the small ones). `release.yml` runs both sweeps again before a tag. The integration legs run without
`-race`; the unit suites keep it.

A pull request whose every changed file is markdown or under `docs/`
(`DOCS_ONLY_PATTERN`) is docs-only: the `preflight` job says so, and the run is
`preflight`, `docker-build`, `lint`, `lint-gates` and `ci-gate`.
`docker-build` builds the toolchain image alone: no job of a
docs-only run uses the integration image, so it builds none and outputs an
empty `it_image`.
`lint` runs `make lint` and then `make deps-check`, which reads `go.mod` and
the module proxy and needs no build output (a module behind its
dependency floor fails the pull request, not `main` after the merge), and
`lint-gates` runs `make lint-gates`.
`preflight` runs `make check-public-releasable`, which scans the whole
tracked tree, docs included, and skips its two code-only steps (the
go-objstore import check and the compose-target check). Those jobs still
succeed, so `ci-gate` needs no exception for them. Every job of the code tier
(`image`, with the build-tag assertion and the builds, the unit-suite jobs
`coverage`, `coverage-merge`, `test-clusterproof`, `coverage-fts`, `test-tags`,
and `integration-cluster`) carries exactly
`if: needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs.docker-build.outputs.it_image != ''`,
needs `preflight` and `docker-build`, and is skipped; the web tier's
`test-typescript` carries
`if: needs.preflight.outputs.docs_only != 'true' && needs.docker-build.outputs.toolchain_image != ''`
and is skipped too. The gates that read `docs/` --
`check-publication-bound`, `check-integration-feature-coverage` and
`check-no-alias-language` -- run in `make lint-gates` (the last two through `check-action-pins`, which runs all of `test/buildgates`), so the
`lint-gates` job runs every one of them for a docs-only pull request, in the
`merge_group` run when the pull request's own run is short (#3044). `preflight` decides nothing off a pull request
or under `ci:full`: those runs are never docs-only.

A pull request that is not docs-only and whose every changed file is
markdown, under `docs/` or under `sdk/typescript/` (`WEB_ONLY_PATTERN`) is
web-only, unless a changed file matches `WEB_GO_PATTERN`: the TypeScript
files a Go test reads (the Wails and REST clients `sdk/typescript/src/wails.ts`
and `rest.ts` and the wire fixtures under `sdk/typescript/test/fixtures/`;
`test/buildgates/ci_web_only_test.go` fails when a Go test reads another).
An empty pattern, a failed diff, an empty list, a run off a pull request and
`ci:full` all leave web-only false. A web-only run is the docs-only run plus
`test-typescript`, which builds and tests the SDK:
`docker-build` builds the toolchain image alone and outputs an empty
`it_image`, `lint` skips its gosec step, and the code and full jobs skip. No
CI Go job embeds a front end build (`GO_BUILD_TAGS` holds neither `desktop`
nor `webui`; the console front end lives in the qrdb-console
repository).

The `ci:full` label selects no tier (ci-template v1.41): every non-draft pull
request already runs the full tier. ci.yml reads it into `CI_FULL_LABEL`, and
it only keeps a pull request off the docs-only and web-only paths, so a
docs-only or web-only change that must still run the code and full tiers
carries it.

`ci.yml`'s concurrency block has a literal `cancel-in-progress: true` and a
`main`-specific group. A pull request's ref is one group, so a newer push to
it cancels that ref's older run. On `main` the group carries the event and the
commit, so no `main` run cancels another: a push to `main` leaves the run of
the previous `main` commit to finish, and every merge keeps a completed run.
A scheduled run's group is `schedule-<repository>`, so a
repository has one scheduled run at a time and a newer one cancels the older.
No expression reaches `cancel-in-progress`. The other workflows on pull
requests keep one group per ref (handbook `devops.md` §9), whose
`cancel-in-progress` expression spares `main`.
`test/buildgates/ci_tiers_test.go` holds both values.

`ci.yml` runs on ci-template v1.27.0's `schedule:` trigger, here a nightly
scheduled run, which selects the full and nightly tiers on main, soak included.
It is the only scheduler; there is no host cron, timer or watcher.

A scheduled run no longer yields to `main`: the template's
`schedule-guard` job held the self-hosted fleet's large-disk jobs while a
push run on `main` was in flight, and on hosted runners, where every job has
its own machine, there is no shared host to protect, so DS-7377 removed it.

No other workflow has a `schedule:`. `nightly.yml` (trivy's full report and the signal job) runs only
on `workflow_dispatch`, and is dispatched by hand each night.

`lint`, `lint-gates`, `image` and the unit-suite jobs run every stage of the
handbook CI standard (`ci-standard.md`) in the one image built from
`build/docker/devcontainer/Dockerfile` at the commit under test, once, by
`docker-build`, and loaded from its run artifact: `lint` the lint, deps-check and, on the nightly
schedule, the lint sweeps; `lint-gates` the lint gates; `image` the server and
headless CLI build and, in the full tier, the linux/arm64 release cross-build
and security in its `toolchain`
stage, then `trivy image` over its `integration` stage; `coverage`,
`test-clusterproof`, `coverage-fts` and `test-tags` one unit
suite each. Each stage container is bounded to the runner's CPUs
and its memory less 2 GiB for the runner itself, with no swap
(`scripts/in-toolchain-image.sh`); `GOMAXPROCS` and go's `-p` are derived
from that bound, never written down.
`test-typescript` (the TypeScript SDK and the desktop frontend) and
`preflight` (the docs-only diff, then the import-boundary, public-releasable
and compose-target gates) run on the runner beside them.

`image`'s two scans (`make security`'s trivy leg and
`make trivy-image`), scan only with a vulnerability database younger than
`TRIVY_DB_MAX_AGE_HOURS` (24). `scripts/trivy-certified-db.sh` tries the
runner's configured cache first, then trivy's documented pair in order,
`mirror.gcr.io/aquasec/trivy-db:2` then `ghcr.io/aquasecurity/trivy-db:2`,
certifying each with the same age check, and fails closed when none is fresh.
A fallback widens where the database may come from, never how
old it may be.

`integration-features` is one job with one matrix leg per feature, each
carrying its literal feature: each leg runs
`make integration-test-features IT_FEATURES_IN=image`, which runs
`make integration-test IT_FEATURE=<feature>` in that `integration` image,
prints a PASS/FAIL line with its seconds and fails the leg if it failed. The
legs together with `integration-cluster`'s two legs (the code-tier legs that
run the multi-node suites, #1749; in the merge queue's run when the pull request's is short) name every feature of
`make -s print-integration-features` once; each leg has its own 120-minute
limit, far above the longest feature, `barrier-seal`, at about 580 s, and the
legs run in parallel, so the job takes as long as its slowest feature
(engineering.md, "Per-feature integration jobs").
`ci-gate` needs the job once and reads its aggregate result, which is
`failure` when any leg fails. `integration-standalone` runs the Docker `test/integration/api`
suites on the `dev-integration` stage image of `build/docker/devcontainer/Dockerfile`.

`test/buildgates/ci_tiers_test.go`,
`test/buildgates/ci_image_digest_test.go` and
`test/buildgates/feature_jobs_gate_test.go` hold the tiers, the image hand-off, the gate, the
triggers and the feature legs together; see engineering.md.

A draft pull request runs no CI: every job
skips on `pull_request.draft`, CI Gate fails on a draft, and the workflow has
no `edited` or `ready_for_review` trigger. A PR leaving draft starts its run
with an empty commit or a merge of main.

## Rejected alternatives

- **A workflow that creates the tags**, dispatched by the operator or
  triggered some other way. Rejected because a bot identity existing only to
  re-perform a push the operator is already trusted to make is overhead with
  no corresponding safety gain.
- **A version input on a dispatch trigger.** Rejected because `VERSION` would
  then be derived from the input, and a release would bypass the review of
  the VERSION and CHANGELOG commit.
- **A tag-push trigger that cuts the REST of the lockstep set** on seeing the
  root tag. Rejected because the first tag would already be published before
  the workflow ran, which is exactly the skew `release-alpha`'s single atomic
  push exists to prevent. The tag-push trigger this repository uses instead
  only validates a set `release-alpha` already published together.

## Release kinds

This repository cuts **internal** releases (`vX.Y.Z-alpha`) on its development
forge. The project agent prepares the release (the VERSION and CHANGELOG
commit) and, once it is merged and CI is green on `main`, cuts and pushes the
tags itself. Release candidates and public releases are cut under the
organisation's release policy and are out of scope here; a public release is
published separately and only with the owner's approval
(version-control.md §5a) — the same `push: tags` event, wherever it lands,
is what the Release workflow validates and annotates.
