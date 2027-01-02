# Release — Engineering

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

## Where it lives

| File | Holds |
|---|---|
| `Makefile` — `release-alpha` | the release recipe, run by hand: explicit version, lockstep audit, CHANGELOG reconciliation, standalone resolution of each nested module, duplicate-tag check, signed annotated tags, one atomic push, and a probe that asks the remote what it holds when a push reports failure |
| `.github/workflows/release.yml` | the Release workflow: `push: tags: ["v*"]` and `workflow_dispatch:` (no inputs; a tag ref only), `validate`, the gate jobs (`gate`, `gate-sweeps`, `gate-tags`, the `coverage` legs and `coverage-merge`), `image` (`ghcr.io/${{ github.repository_owner }}/go-qrdb`) and `publish`, no bot secret of any kind |
| `.github/workflows/release-on-push.yml` | one `-alpha` tag per green push to `main`: `workflow_run` of CI on `main`, success and push only; creates no tag on a commit a `v*` tag already names; next version from the highest `v*` tag, VERSION the floor; root and lockstep module tags in one atomic push, no force; then `gh workflow run release.yml --ref <tag>`, up to five tries, unless the tag has a release or a Release run under way; a re-run does the same for a tag the workflow pushed itself |
| `scripts/check-tag-lockstep.sh`, `scripts/lockstep-modules.sh`, `lockstep-baseline` | the lockstep audit and the module-set derivation both the publisher and the auditor read |
| `scripts/check-version-reconciled.sh` | VERSION/CHANGELOG/tag reconciliation, run by `release-alpha`, by the Release Lockstep workflow, and by `validate` above |
| `.github/workflows/release-lockstep.yml` | the defence-in-depth audit on every release tag push, every push to `main` and every pull request to `main`: the lockstep audit and the VERSION/CHANGELOG reconciliation, each after its own fixtures |
| `Makefile` — `check-mod-tidy`, `scripts/check-mod-tidy.sh` | the `make lint-gates` step that runs `go mod tidy -diff` in every tracked module outside `testdata/`, so an untidy `go.mod` or `go.sum` fails the change that makes it rather than the release. It fails two ways: `go.mod/go.sum is not tidy in: <module>` with the diff, when the module is untidy; `tidiness is UNKNOWN in: <module>` with the tool's error, when `go mod tidy -diff` could not run there (a download timeout, a module missing from the cache), which says nothing about whether the module is tidy. Only the second is retried, once. `test-mod-tidy` is its self-test |

## Invariants

- **Only release-on-push.yml's two tag steps write tags, and no workflow runs
  `make release-alpha`.** `test/buildgates` scans every workflow file,
  `release.yml` included, for a `git tag`/`git push --tags`/`refs/tags/`
  write (a `-C` or `-c` option before the subcommand included) or a
  `make release-alpha` invocation, and fails if it finds either anywhere but
  the steps `Choose the next alpha tag` and `Push the alpha tags` of
  `release-on-push.yml`.
- **`release.yml`'s triggers are `push: tags: ["v*"]` and
  `workflow_dispatch:` with no inputs.** Not the lockstep modules' own tags
  (`sdk/go/v*` does not match the glob `v*`), not a push to `main` (that is
  released through release-on-push.yml's tag), and nothing else —
  `test/buildgates` fails on an added trigger, and `validate` fails a
  dispatch on a ref that is not a tag.
- **release-on-push.yml's shape is pinned.** `test/buildgates`
  (`releaseOnPushDefects`) holds it to: `workflow_run` of `CI`,
  `types: [completed]`, `branches: [main]`; the job's
  `if: conclusion == 'success' && event == 'push'`; checkout of
  `head_sha` with `fetch-depth: 0`; no second tag on a commit a `v*` tag names, and the
  `pushed` output when `github-actions[bot]` is that tag's tagger; the
  version-sort command; the lockstep module tags and
  `check-tag-lockstep.sh`; `git push --atomic` with no force or delete;
  `gh workflow run release.yml --ref "${TAG}"` for the chosen or the `pushed`
  tag, in a bounded retry after the checks for a Release run and a release,
  with a non-zero exit when no try succeeds; job permissions exactly
  `contents: write, actions: write`; and
  `concurrency: {group: release-on-push, cancel-in-progress: false}`.
  `TestReleaseOnPushChoosesTheNextAlphaTag` runs the version step on fixture
  histories and `TestReleaseOnPushPushesLockstepTagsAndNeverMovesOne` runs
  the push step against a bare origin. `TestReleaseOnPushRerun` and
  `TestReleaseOnPushDispatch` run the steps with a stub `gh`: a re-run after
  a failed dispatch, a hand tag, a release or a Release run already there, a
  dispatch that fails and then succeeds, and a state that cannot be read.
- **`release-alpha` never writes VERSION and never commits.** It tags `HEAD`
  and refuses, before any tag is created, unless three things
  hold: `VERSION` on `HEAD` already names the requested release (otherwise:
  "VERSION on HEAD names X, not Y; merge the VERSION/CHANGELOG bump first"),
  `HEAD` carries an SSH signature, and `HEAD` is exactly what the remote's
  `main` holds. The first two are checked before anything is fetched, the
  third after the tags are fetched. `VERSION=` is still a required argument, as the operator's
  statement of what they expect to publish; it is checked against the file
  and never replaces it.
- **Every tag `make release-alpha` makes is annotated, SSH-signed and on the
  release commit**, verified per tag before anything is pushed, and the whole
  set is audited for lockstep before the push. Any failure before the push
  removes every tag the run created. The tags release-on-push.yml makes are
  annotated and unsigned: `github-actions[bot]` creates them with `git tag -a`.
- **The push is one `git push --atomic`** of exactly the release tags, never
  `--tags` and never a branch.
- **`validate` retries the lockstep audit.** The atomic push makes the server
  apply every tag together; it says nothing about how soon a `git fetch` on a
  different connection observes all of them, so the step fetches and
  re-audits up to ten times, three seconds apart, before failing.
- **The gate jobs run the same commands as the lint, build and unit-test
  stages of ci.yml's `lint`, `lint-gates`, `lint-sweeps`, `image` and unit-suite jobs**
  against the exact tagged tree, not a re-run of every ci.yml step — see
  architecture.md for why the rest is skipped. They run side by side, each
  under its own limit on a hosted runner: `gate` runs `make fmt`,
  `make vet`, `make lint`, `go build ./...` and `make build-server`;
  `gate-sweeps` runs `make vet-tags` and `make secure-analyzer`; `gate-tags`
  runs `make test-tags`; the `coverage` legs run `make coverage-leg` over
  `make -s print-coverage-legs`, and `coverage-merge` runs `make
  coverage-merge`, the one repo-wide coverage gate over every leg's profile. The two
  sweeps, `make vet-tags` and `make secure-analyzer`, run here on every tag,
  and in ci.yml as its own `lint-sweeps` job (`make lint-sweeps`, a matrix of
  the two), which a docs-only run, a web-only pull request, one that changes no
  `CODE_PATTERN` file, and a merge queue run whose tree its pull request run
  already proved all skip.
  `make lint` includes `lint-workflows`, which runs actionlint over
  `.github/workflows/` and `.gitea/workflows/` after asserting the binary is
  the pinned `ACTIONLINT_VERSION` (`scripts/tool-pins.sh`, the only copy of
  the pin; ci.yml carries none). The tool is baked into the toolchain image. Where it is missing,
  `scripts/require-tool.sh` installs the pinned version with `go install` on
  github.com, as in `release.yml`'s `gate`, and fails on any other forge; a
  mismatched version fails the gate everywhere.
- **`image` needs `validate`, `gate`, `gate-sweeps`, `gate-tags` and
  `coverage-merge`; `publish` needs those five and `image`**, and addresses the forge's
  own releases API through `${{ github.api_url }}` rather than a hardcoded
  host, so the same workflow file publishes correctly on Gitea and on
  GitHub. It authenticates with the run's own token
  (`${{ secrets.GITHUB_TOKEN }}`, scoped by its job's own
  `permissions: contents: write`) — there is no separate bot identity.

## Credentials

**None.** The operator's existing git identity signs every tag
`make release-alpha` makes, release-on-push.yml pushes its unsigned tags with
the run's own token (`contents: write, actions: write`), and the Release
workflow's `image` job (`packages: write`, for ghcr.io) and `publish` job
(`contents: write`) use the run's own token, scoped by each job's
`permissions:` block. Nothing here needs a dedicated secret or variable.

## Tests

| Test | Proves |
|---|---|
| `scripts/check-release-alpha_test.sh` (`make test-release-alpha`) | the recipe against a local bare remote and a throwaway signing key, with the merged bump as the fixture's state: HEAD is tagged, no commit is made, every tag is signed and on HEAD, exactly the two tags are pushed, and its refusals, among them a VERSION argument the file does not name, a bump the remote's `main` does not hold, and an unsigned HEAD |
| `scripts/check-tag-lockstep_test.sh` (`make test-tag-lockstep`) | the audit refuses a skewed set, including one whose deepest module's tag sits on another commit |
| `test/buildgates/release_workflow_test.go` | `release.yml`'s shape, with a mutation for each property: an added trigger, a widened tag pattern, a hand-written tag push, a call to `make release-alpha`, a lockstep audit with no retry or none at all, a skipped VERSION/CHANGELOG check, a gate job (`gate`, `gate-sweeps`, `gate-tags`, the `coverage` legs and `coverage-merge`) missing one of the matching ci.yml commands, `publish` losing its write permission or its dependency on `gate` or `coverage-merge`, a hardcoded `github.com` instead of `github.api_url`, a `RELEASE_BOT` reference, and a step that tolerates failure. It also scans every OTHER workflow file for the same tag-write and `release-alpha` violations |
| `test/buildgates/action_pins_test.go` | every `uses:` is pinned to a 40-hex commit |
| `test/buildgates/ci_tiers_test.go` | ci.yml's tiers (see architecture.md, "CI tiers"). Every job is in `ci-gate`'s `needs` and has a `check` line tagged `pr`, `web`, `code`, `full`, `pull`, `nightly`, `clusterproof` or `publish`, except the jobs outside the gate, each held to its own `if:`: `deps-bump-dispatch`, `failure-issue`, `queue-sweep`, `affected-audit` and `integration-standalone-arm64`. Each tagged job carries the `if:` of its tier and needs `preflight` and the image job that `if:` reads: `web` runs unless the change is docs-only or touches no TypeScript SDK component; `code` unless it is docs-only, web-only or changes no `CODE_PATTERN` file; `full` needs `CI_FULL_TIER` too (not a pull request without the `ci:full` label, not a dispatch off `main`); `pull` runs on a pull request alone; `nightly` on the schedule or a dispatch; `clusterproof` also on a pull request that changes the cluster proof; `publish` on a push to `main`. A PR-tier job carries no `if:` of its own beyond the draft, docs-only push and preflight verdict skips, and needs no job of a narrower tier; a code job needs no full-tier or nightly job. Every `integration-*` suite but `integration-cluster` is `full`. `ci-gate`'s FULL_TIER, NIGHTLY, CLUSTERPROOF, DOCS_ONLY, WEB_ONLY, DOCS_PUSH and PULL are the same conditions. The pull_request trigger lists `opened`, `synchronize`, `reopened` and `ready_for_review` and not `labeled` (a label change starts no run). These jobs are pinned by name: `prTierJobs` (`preflight`, `lint`, `lint-gates`, `code-review-tests`), `webTierJobs` (`test-typescript`), `codeTierJobs` (`image`, `lint-sweeps`, `coverage`, `coverage-merge`, `test-clusterproof`, `coverage-fts`, `test-tags`, `integration-cluster`, `template-harness`), `fullTierJobs` (`integration-standalone`, `integration-features`, `fips`), `nightlyTierJobs` (`soak`) and `clusterproofTierJobs` (`clusterproof-soak`), and the tag counts carry discovery floors, so an empty parse cannot pass. It runs `ci-gate`'s real script under bash: a skip passes only where the job's tier or preflight's verdict excuses it, and `cancelled`, `failure`, an unreadable result and an unreadable FULL_TIER, NIGHTLY, CLUSTERPROOF, DOCS_ONLY, WEB_ONLY, DOCS_PUSH or PULL fail, including the `integration-features` matrix's aggregate result when one leg fails or is cancelled. It also scans every workflow on pull_request: `ci.yml`'s concurrency group is `schedule-<repository>` for the schedule, carries the commit for a push to `main` and the event for any other run on `main`, and is the ref elsewhere, with `cancel-in-progress` false on a push, a merge queue run and the schedule; every other one has the ref-keyed group with `cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}`. Only `ci.yml`, `nightly.yml` and `codeql.yml` may have a `schedule:`; `ci.yml`'s is exactly one entry, cron `0 4 * * *`, 04:00 UTC every night. Each rule has a fixture mutation that must redden it |
| `test/buildgates/no_deprecated_test.go` (`TestNoLegacyOrDeprecatedAliasLanguage` alone is `make check-no-alias-language`; `make lint-gates` runs it with the rest of `test/buildgates` in `check-action-pins`) | no Go source, proto, CLI command or `docs/*.md` file carries a deprecated declaration, a redirect stub or legacy-alias language. The `docs/` scan is in `make lint-gates` as well as `make test` because a docs-only pull request runs lint and skips the unit suite |
| `test/buildgates/ci_logs_test.go` | no CI log carries a forge credential: every ci.yml job is in `credentialJobs` or in `unmaskedJobs` (`ci-gate`, `row`, `signatures`, `failure-issue`, `queue-sweep` and `deps-bump-dispatch`, which print only job results or hold no credential); in every job of `credentialJobs` (`affected-audit`, `toolchain`, `integration-image`, `publish`, `lint`, `lint-gates`, `lint-sweeps`, `image`, `coverage`, `coverage-merge`, `test-clusterproof`, `coverage-fts`, `test-tags`, `test-typescript`, `preflight`, `integration-standalone`, `integration-standalone-arm64`, `integration-cluster`, `integration-features`, `fips`, `soak`, `clusterproof-soak`, `template-harness`, `code-review-tests`, `gitleaks`) the first step after the checkout is "Mask the forge credentials", and it masks `GIT_CONFIG_KEY_0`, `GIT_CONFIG_VALUE_0` and the token inside a `*://*:*@*` URL with `::add-mask::`; no step in ci.yml runs `env`, `printenv`, `set -x` or `set -o xtrace`, or prints a `.env`, a `gomodauth` file or `MODULE_ENV_FILE`; ci.yml's `GO_BUILD_TAGS` is exactly, in order, the set `make -s print-build-tags` composes. Each rule has a fixture mutation that must redden it |
| `test/buildgates/fips_legs_test.go` | the `fips` job's parallel shards run the whole unit suite, sharded and never narrowed: the union of `make -s print-fips-leg-packages FIPS_LEG=<shard>` over `make -s print-fips-legs` is exactly the packages of `make test` (`go list` of `make -s print-test-pkgs`) and `make test-sdk` (`go list ./...` in `sdk/go`), each listed in its own module's directory, and holds every package a unit leg runs (`make -s print-unit-leg-packages`); no shard is empty, no package is in two shards, the shards' counts differ by at most one, and ci.yml's `fips` matrix is one literal `include:` list naming every shard once on each of the modules `v1.26.0` (which `RELEASE_FIPS_MODULE` must be) and `latest`, with `FIPS_ENV` built from `${{ matrix.module }}`, each with its own `minutes` limit over 5 and at most 350, with `timeout-minutes: ${{ matrix.minutes }}`, `fail-fast: false` and one step without `-race`, running `make test-fips-leg FIPS_LEG='$FIPS_LEG'` from `${{ matrix.leg }}` with `GOTEST_TIMEOUT=$((FIPS_LEG_MINUTES - 5))m` from `${{ matrix.minutes }}`; discovery floors on the shard and package counts, and a fixture mutation for each rule |
| `test/buildgates/fips_split_test.go` | a package the unit (coverage) legs split by test name runs each of its top-level tests in exactly one of its legs: every `Test`, `Fuzz` and `Example` function `go list` and `go/parser` find in the package's test files under `make -s print-build-tags` is selected by the `-run` and `-skip` patterns `make -s print-unit-leg-filter UNIT_LEG=<leg>` prints for exactly one leg, each split leg names one package, and every pattern compiles and holds no `/`, quote, comma or space; discovery floors on the split-package and test counts, and a case for each rule |
| `test/buildgates/coverage_legs_test.go` | the sharded unit suites: ci.yml's and release.yml's `coverage` matrices are exactly `make -s print-coverage-legs`, each leg named once, no other axis, `fail-fast: false`, a literal `timeout-minutes` of at most 350 with go test's `GOTEST_TIMEOUT` that limit less 5 minutes, one step running the matrix's leg, and the leg's profile uploaded as `coverage-leg-<leg>`, in ci.yml after it is copied out of the stage (`IN_IMAGE_COPY_OUT`); each workflow's `coverage-merge` needs `coverage`, downloads every `coverage-leg-*` profile into `coverage/` and runs `make coverage-merge`. The legs together measure every package of the coverage suite, each in one leg or only in legs split by test name. Discovery floors on the leg counts, and a fixture mutation for each rule |
| `test/buildgates/make_legs_test.go` | the splits of `make test-tags` and `make lint-gates` into CI legs: ci.yml's `test-tags` and `lint-gates` matrices are exactly `make -s print-test-tags-legs` and `make -s print-lint-gates-legs`, `fail-fast: false`, each with one step running `make -k test-tags TEST_TAGS_LEG=<leg>` or `make lint-gates LINT_GATES_LEG=<leg>`, and the legs' parts (`make -s print-test-tags-parts TEST_TAGS_LEG=<leg>`, `make -s print-lint-gates LINT_GATES_LEG=<leg>`) together are what the target runs unsplit, each part in one leg; a fixture mutation for each matrix rule. Also that `make test-tags TEST_TAGS_NARROW=1`, which runs the full-tag rung over `TEST_TAGS_FULL_PKGS` alone, drops no package the coverage legs do not run; unset, as in ci.yml, the rung runs over every package of `TEST_TAGS_PKGS`, and ci.yml may set it only off a pull request. `make -s print-test-tags-full` names the full rung's set, which must be `make -s print-build-tags`, the packages the narrowed rung runs over (`TEST_TAGS_FULL_PKGS`, never none) and the coverage legs (`TEST_TAGS_FULL_LEGS`) whose `print-unit-leg-filter` is empty; every other package of `TEST_TAGS_PKGS` under that set is in one of those legs' `print-coverage-leg-packages` (`TestTestTagsFullRung`) |
| `test/buildgates/integration_image_warm_test.go` | the integration image warms the build cache every feature run uses: every `qrdbdharness.BuildBinary` call in `test/integration` resolves to a constant package and tag set, and the Dockerfile's `integration` stage runs `go test -c` of `./test/integration` under `IT_TAGS` and, for each of those calls, qrdbdharness's own `go build -buildvcs=false -tags "<set>"` of its package (a package of the pinned release is built in the `integration-deps` stage it starts from; `${IT_HARNESS_TAGS}` is read as `qrdbdharness.DefaultBuildTags`, which `integration_image_binaries_test.go` holds `make -s print-it-harness-tags` to); a floor on finding `./cmd/qrdbd` under the default tags, and a fixture mutation for each rule. `compose_tmp_test.go`'s `TestComposeGocacheCopiesUp` holds compose.yaml's `integration` service to a named `gocache` volume on `/gocache` in the long form stating `nocopy: false`, so a fresh project's volume starts as the image's warmed `/gocache` |
| `test/buildgates/ci_runners_test.go` | where the workflows run. In ci.yml a job's `runs-on` is the literal `ubuntu-latest`, `preflight`'s choice of pool (`runner`, or `runner_docker` for a job that needs Docker), or one of the pinned expressions that send a named job to a pool: the unit and FIPS jobs on a push to `main`, a same-repository pull request and a merge queue run, the integration jobs and the light jobs on a merge queue run alone. `integration-standalone-arm64` alone runs on `ubuntu-24.04-arm`. A job of any workflow that names a self-hosted label carries a `# self-hosted: <category>: <reason>` comment, the category `hardware` or `oversize` (`credential` for `code-review.yml`'s `review` alone), and runs no fork's pull request. ci.yml has no `pull_request_target` trigger and no step that wipes a hosted runner's disk (`sudo rm`, `docker prune`) without `runner.environment == 'github-hosted'`; `test-typescript` leaves no credential in its checkout and installs no apt package; no `if:` splits on `github.server_url` but in the jobs the test lists and in `batch.yml`; no removed script is back in `scripts/`; every job outside `code-review.yml` has a `timeout-minutes` of at most 350; every `actions/cache` save but the image digest records is `actions/cache/save` under `env.CI_CACHE_SAVE == 'true'` (the nightly schedule on `main`) and `runner.environment == 'github-hosted'`, nothing ORed, never the combined action; no workflow writes a `GOMAXPROCS` or `go -p` count. Discovery floors on the workflow and job counts, and a fixture mutation for each rule |

## Test tooling this feature folder also owns

No `docs/testing/` folder exists, so the per-feature integration-test
tooling that spans every OTHER folder documents itself here, beside the
other whole-tree test/buildgates gates this file already tracks.

Two rules hold for any change to this tooling. `lint-gates` keeps `vet` and
`vet-sdk` until a comparison shows that golangci-lint's `govet` runs the same
analyzers under the same tag sets. A file of `test/integration/api` moves into
a self-spawned feature suite only with a table, in the pull request, that maps
each of its tests to an equal or stronger one.

| File | Holds |
|---|---|
| `test/integration/features.mk` | the ONE table mapping every `docs/<feature>/` folder to the integration test files, relative to `test/integration/`, whose `Test` functions belong to it |
| `Makefile` — `integration-test-%` | the pattern rule, one target per feature (`make integration-test-<feature>`), that reads `features.mk`, extracts the mapped files' `Test` function names and runs exactly them over the self-spawned `sdk/go/testutil/qrdbdharness` suites — no Docker |
| `Makefile` — `test-pkg` | `make test-pkg PKG=./pkg/foo/...`: one package's unit tests under the same tags `make test` uses |
| `scripts/touched-features.sh` (`make test-touched-features`) | `touched-features.sh <base> <tip>` (HEAD must be `<tip>`, else exit 2) or `--files` (paths on stdin) prints, sorted, the features whose `make integration-test-<feature>` the diff needs, read from `features.mk` only through `make -s print-integration-feature-map`; a mapped file also selects the features of every other mapped file that names one of its top-level identifiers (a helper it declares), and an unmapped file naming one prints `ALL`; a path outside every feature's file list (a Go package, `Makefile`, `features.mk`, `.github`, `scripts`, `go.mod`) prints `ALL`, and a docs-only diff (ci.yml's `DOCS_ONLY_PATTERN`) prints nothing. It selects targets only: the section 4 gate that every feature has a target is `make check-integration-feature-coverage`, below |
| `scripts/touched-packages.sh` (`make test-touched-packages`) | same arguments; prints, as `./<dir>` for `make test-pkg PKG=`, the root-module packages the diff changed and their direct importers (`Imports`, `TestImports`, `XTestImports` read under `make -s print-build-tags` and under each `make -s print-optional-test-tags` tag, today `qrdb_fts`); a selected package with files behind such a tag also prints `./<dir> WITH_<FLAG>=1` (e.g. `./pkg/fts WITH_QRDB_FTS=1`), which `make test-pkg PKG=` compiles with the tag added to `BUILD_TAGS` (also when `GO_BUILD_TAGS` overrides the composed set); a renamed file counts at both ends (`git diff --no-renames`); a `.go` path whose directory holds no `.go` file (a deleted package), `go.mod`, `go.sum` or `Makefile` prints `ALL`, nested modules (`sdk/go` and the rest with their own `go.mod`; a `go.mod` under `testdata/` is a fixture and counts for its owning package) and docs-only paths print nothing; a `go list` that fails under any of those tag sets exits 2 and prints nothing |
| `scripts/lint-scope.sh` (`make test-lint-scope`) | the scope of lane-verify's touched gates, `make lint LINT_BASE=<base> LINT_TIP=<tip>` and `make vet-tags VET_BASE=<base> VET_TIP=<tip>`; CI runs both without a base, the full gate. `lint-scope.sh <base> <tip>` (or `--files`) prints `touched-packages.sh`'s `./<dir>` lines (without their `WITH_` flag), the root packages that import a changed package of a nested module, and `./<module>/...` for each nested module (`sdk/go` alone for lint) that changed or, resolving this tree through a local `replace`, imports a selected package; nothing on a docs-only diff; `ALL` on `go.mod`, `go.sum`, `go.work`, a `.golangci*` file, `Makefile` or a scoping script (`lint-scope.sh`, `touched-packages.sh`, `vet-modules.sh`), on a tip that is not `HEAD`, and when any listing fails. `--lint` runs `golangci-lint` under `LINT_TAGS` on the scoped root packages that build under it and on `sdk/go` whole; `--vet` hands the scope to `scripts/vet-modules.sh --vet <sets> <GORM_TAGS> <packages>`, which vets the listed packages of each module under every declared set of that module (a set building none of them is skipped) and skips the modules it does not name; `ALL` runs the full gate |
| `test/buildgates/feature_integration_coverage_test.go` (`make check-integration-feature-coverage`) | every `docs/*/architecture.md` folder has a `features.mk` entry, and every non-Docker integration `Test` function is named by some feature's file list |
| `Makefile` — `INT_FEATURES`, `print-integration-features` | every feature whose `features.mk` entry maps at least one file, sorted: the features CI's `integration-features` and `integration-cluster` legs run between them. `make -s print-integration-features` prints them |
| `Makefile` — `print-integration-feature-map` | one line per feature in `INT_FEATURES`: the feature, then the `test/integration` files its `integration-test-<feature>` selects; `scripts/touched-features.sh` reads the table through it, never a copy |
| `Makefile` — `integration-test-features` | runs each feature in `IT_FEATURES` past a failing one, prints a PASS/FAIL line with seconds per feature and a summary naming the failures, and fails if any failed; an unknown name is a FAIL. `IT_FEATURES_IN=host` (default) runs `integration-test-feature`, `image` runs `integration-test IT_FEATURE=<f>` |
| `test/buildgates/feature_jobs_gate_test.go` (also run by `make check-integration-feature-coverage`) | ci.yml's `integration-features` matrix is only `include` entries, each exactly a literal `group` name (unique) and a non-empty literal `features` list (space separated; a feature split by test name appears as `<feature>:<leg>`), and the lists together name every feature of `make -s print-integration-features` that `integration-cluster` does not run exactly once and nothing else (a missing, duplicated or unknown feature fails with the feature and its fix), and that list is exactly the `features.mk` entries that map a file; each group needs `integration-image` and `preflight` and runs, after the checkout, the "Mask the forge credentials" step first, "Mask the LAN addresses" and "Free the runner's disk" (none runs `make`), the download of the `it-image` artifact to `$RUNNER_TEMP/it-image` (after the LAN CI registry pull `pull_it`, and skipped when it pulled), `scripts/ci-image.sh load` behind `[ "$PULLED" = true ] ||` with `IMAGE` and `ID` bound to `integration-image`'s `it_image` and `it_id` handing the verified image ID, never the tag, on as `IT_IMAGE`, `make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image IT_PROJECT="$IT_PROJECT" IT_PREBUILT=1` with `IT_FEATURES: ${{ matrix.features }}` in the job env, and `make docker-down-it` under `always()`, with an `IT_PROJECT` that starts `qrdb-ci-` and carries the run, the attempt and the group, and no job-level `IT_IMAGE`; `make -s it-image` prints a stable `qrdb-ci-it:<16-hex hash>`, `make docker-down-it` removes no image, and a concurrent load of the image does not make `make docker-build-it` fail; `timeout-minutes` is a literal of at most 120; `fail-fast` is `false`; the job carries the full-tier `if:`; ci.yml runs on push and pull_request. Each rule has a fixture mutation that must redden it |
| `test/buildgates/unplaced_suites_test.go` | every test suite of the repository runs in a merge queue or nightly job, or is an entry of `test/buildgates/unplaced_suites.yml` with its reason. A suite is a Go module with tests, a build tag set or a `features.mk` feature of `test/integration`, or a TypeScript package with tests. The suites come from the tree and `features.mk`; the jobs come from `.github/workflows/*.yml` and a dry run of the make targets they call, so nothing lists the suites that run. An unlisted suite no job runs, an entry for a suite that does not exist or that a job runs, a second entry and an entry without a reason each fail |
| `test/buildgates/apk_index_sum_test.go` | `make -s apk-index-sum`, against a stub `docker`, resolves the repository's Dockerfile to the `GO_IMAGE` that `scripts/tool-pins.sh` pins and prints only a sha256; the bare `scripts/apk-index-sum.sh` refuses that Dockerfile (its `FROM ${GO_IMAGE}` has no ARG default, so a default there would be a second copy of the pin); and ci.yml reads the sum only through `make -s apk-index-sum`, never the bare script, in the jobs that build an image (`toolchain`, `integration-image`) and in `publish`: every other job loads that build |
| `test/buildgates/ci_image_digest_test.go` (run by `make test` and `make check-action-pins` with the rest of `test/buildgates`) | the workflow env `CI_PUBLISH` is exactly a push to `main`; the build jobs (`toolchain`, `integration-image`) save each image with `scripts/ci-image.sh save`, upload it as `toolchain-image` or `it-image` from `<dir>/image.tar` with `if-no-files-found: error` and output the image and its ID; `publish` alone sets `packages: write`, pushes only with `scripts/ci-image.sh push` under `env.CI_PUBLISH == 'true'`, with nothing ORed or negated around it, and `secrets.GITHUB_TOKEN`, and outputs each family's digest reference; no other job logs in, pushes, pulls or holds the token, save the LAN CI registry hand-off: the address is the repository secret `secrets.CI_IMAGE_REGISTRY`, bound only as `CI_REGISTRY` in the env of each job that reaches it (never the workflow env, a job output or a repository variable, which is not masked) and used in a `run:` script only as `"$CI_REGISTRY"`, never interpolated with `${{ }}`, which the Run log prints expanded; a build job pushes credential-free in its step `id: registry`, only under `env.CI_REGISTRY != ''` and `runner.environment != 'github-hosted'`, with the canonical script that writes each family's tag output on a successful push alone and a warning, never a failure, on a refused one, and outputs each family's `registry_*_tag` from `steps.registry.outputs`; its build step sets `CI_IMAGE_DIGEST_DIR` under `<temp>/ci-image-digests`, a step `id: names` outputs each family's `*_record` (the content-hash name, `:` as `_`), and each record is restored with `actions/cache/restore` before the build (path `<temp>/ci-image-digests/<record>`, key `ci-image-digest-<record>-<run_id>-<run_attempt>`, restore-keys `ci-image-digest-<record>-`) and saved with `actions/cache/save` after it only under `env.CI_PUBLISH == 'true'` and the build's `*_recorded == 'true'`, so only main's own push writes the digest a pull trusts; a consumer pulls only in the canonical step `pull_<family>`, under `env.CI_REGISTRY != ''` and its family's `registry_*_tag != ''`, which checks the pulled `"$REF"` against the family's `*_id` before any `docker tag` and then tags that verified `"$ID"`, never `"$REF"`, as the family's `*_image`, so a rejected pull on a shared docker daemon never moves the image tag; every registry `docker pull`, `push`, `tag` and `rmi` in the push and pull scripts discards its stderr (`2>`), which names the registry address; its artifact download runs under `steps.pull_<family>.outputs.pulled != 'true'`, narrowed by nothing the pull's own `if:` does not share, and its load binds `PULLED` to that output behind `[ "$PULLED" = true ] \|\|`; every consumer needs the build job of its image, reads no `*_ref` and no unknown output, downloads each image artifact to `$RUNNER_TEMP/<artifact>`, loads it with its family's `*_image` and `*_id` outputs before its first stage of that image (`scripts/in-toolchain-image.sh`, `make integration-test`, which also needs `IT_PREBUILT=1`), and never builds or probes for an image (`docker image inspect`, `docker build`, `make docker-build-*`); the consumers are exactly `digestConsumersWant`, at least six. A copy of ci.yml with `lint` reverted to `docker image inspect \|\| make docker-build-toolchain` must fail it, and each rule has a fixture mutation that must redden it |
| `test/buildgates/ci_image_id_handoff_test.go` | every ci.yml step that hands on `IT_IMAGE` writes `IT_IMAGE=$ID`, with `ID` bound to `integration-image`'s `it_id` and checked by `scripts/ci-image.sh load` in the same step (on a pool leg, the ID the LAN CI registry pull step `pull_it` resolved and checked), never the tag (another job on a shared daemon can retag it after the check); every `docker save` saves `"$IT_IMAGE"`, after that hand-on, and refuses a value that is not `sha256:`. The producer: every `scripts/ci-image.sh push` passes its family's ID from the build jobs' outputs, no build job step runs `docker save` or `docker push` itself (the LAN CI registry push is the build job's `registry` step, by ID), and an `always()` step runs `scripts/ci-image.sh untag`. Retention: every job that saves or loads an image on the self-hosted pool ends with `make ci-image-prune`, whose recipe runs `scripts/ci-image.sh prune <hours>` (at most 72), under `always() && runner.environment != 'github-hosted'`, after its last save or load. Each rule has a fixture mutation that must redden it |
| `scripts/ci-image_test.sh` (`make test-ci-image`) | `scripts/ci-image.sh`, against a stub multi-tag `docker`: `pin` gives the ID the build wrote to its ID file a per-run tag and refuses a missing or malformed file; `save` archives that per-run tag, writes the tar and the ID, keeps the recorded ID when another run moves the shared tag before or during the save, refuses an image that was not pinned, refuses an archive whose per-run tag no longer names the ID, and refuses a tag that is not a CI family's content hash; `load` accepts the image the build job built, removes the tar, and refuses a substituted ID, a missing artifact or a malformed ID; `push` takes the recorded ID, logs in on stdin into a private `DOCKER_CONFIG` it deletes, pushes the per-run `ghcr.io/<owner>/<name>:<hash>-main-<run>-<attempt>` created from the ID (never the shared tag), publishes the recorded ID when the shared tag moves between the save and the push, refuses a pushed tag that no longer names the ID and a malformed ID, prints the digest, refuses an empty token and fails on a push with no digest, the token on no command line; a push the registry refuses once succeeds on the next attempt, a push refused on every attempt fails after the last, and a malformed `CI_REGISTRY_ATTEMPTS` or `CI_REGISTRY_BACKOFF` is refused before the login and the push; `check-ref` accepts only a digest reference under the owner in GHCR; `untag` removes only the run's per-run tag; `prune` removes CI image tags (local and pushed names) older than the bound by creation and last tag time, keeps recent, recently tagged, running-container and non-CI images, and every image while a producer holds the image lock, removes an expired image by its ID (with `--force` when several content-hash tags or a digest-only reference name it) and never a shared content-hash tag by name, so a tag another job moves just before the removal keeps its fresh image, and refuses a bound that is not a whole number of hours; `registry-pull` pulls only by the digest recorded under `CI_IMAGE_DIGEST_DIR`, checks it and tags it, and `registry-push` pushes, records the digest and never fails the caller; the `docker-build-toolchain` and `docker-build-it` targets pull before a build and push after it |
| `test/integration/COVERAGE.md` | the per-feature, per-transport (REST/gRPC/QUIC/MCP/Unix/embedded) CLI coverage accounting, and every known gap |
| `Makefile` — `INT_PROJECT`, `INT_IMAGE`, `INT_GPU_IMAGE` | the per-run identity of a Docker integration run, the host plus, in CI, the run, attempt and feature goal (`make integration-test-standalone`, `-cluster`, `-dao`, `-gpu`, `-embedding`, `-rag-ollama`): the compose project, and the images the run builds and runs, `go-qrdb-int:<INT_PROJECT>` and `go-qrdb-int-gpu:<INT_PROJECT>`, exported as `QRDB_INT_IMAGE` and `QRDB_INT_GPU_IMAGE` |
| `Makefile` — `integration-down` | the one teardown of a Docker integration run: `docker compose down -v --remove-orphans` for the run's project, then removal of the run's own images. Every stage calls it after its tests, pass or fail; CI's `always()` teardown steps call it with the job's `INT_PROJECT` |
| `test/buildgates/integration_image_tag_test.go` | every service a `test/integration/api` compose file builds names its image through a required interpolation (`${VAR:?...}`, never a literal tag or a `${VAR:-default}`); each such variable is exported from a Makefile variable derived from `INT_PROJECT`; `integration-image` tags its build with it; every stage that brings the stack up passes `-p $(INT_PROJECT)` and ends with `integration-down`, which removes the images; no workflow runs `docker compose` itself, and every job that runs one of those stages (the Makefile targets that bring the stack up, not a per-feature `integration-test-<feature>`) tears down through `make integration-down` under `always()` with the stage's own `INT_PROJECT` |
| `test/buildgates/integration_job_names_test.go` | with CI's run and attempt in the environment, every `integration-test-<feature>` leg, a second attempt and another run derive distinct `INT_PROJECT`, `INT_IMAGE` and `INT_GPU_IMAGE` on one host, each a valid compose project name and image tag, and one job derives the same names on every invocation, so its teardown finds them |

This table is the engineering-level index of where that tooling lives, kept
beside this folder's other test/buildgates entries.

### The CI image

CI's stages run in one image, built from `build/docker/devcontainer/Dockerfile`
at the commit under test.
The `dev`, `dev-deps`, `dev-integration` and `gpu` stages of the same
Dockerfile are the developer's VS Code container, the Docker
`test/integration/api` stack and the CUDA image, and run no CI stage.
`make docker-build-toolchain` builds the toolchain image alone, under its
content-hash tag, and skips the build when that tag is already on the daemon.
When the runner's environment sets `CI_IMAGE_REGISTRY` (host:port, plain HTTP, no login), `make docker-build-toolchain`, `make docker-build-it` and `scripts/in-toolchain-image.sh` first pull the image from it, and push a build to it (`scripts/image-registry.sh`); a failed or hung pull or push, each bounded by `CI_IMAGE_REGISTRY_TIMEOUT` seconds (default 300), falls back to the build and never fails the job, and each image logs its outcome, such as `pulled <repo>@<digest>`, `miss, built and pushed <repo>@<digest>` or `miss, built, push failed`.
Digest pinning: the plain-HTTP registry is never trusted by tag. The push records the pushed image's repo digest in `CI_IMAGE_DIGEST_DIR` (one `<name>_<tag>` file per content-hash tag), which the build jobs (`toolchain`, `integration-image`) keep in a GitHub Actions cache entry keyed by that tag, never in the repository; a pull asks for `<repo>@sha256:<digest>` only when that record exists and checks the pulled image carries it, and no record or a mismatch is a miss that builds.
`make gosec` is the gosec scan
alone, with no network, which `scans.yml` runs on `main` and
`make security` calls.

| Stage | Holds | Runs |
|---|---|---|
| `base` | the Go toolchain by digest, gcc for `-race`, a non-root user, every module's verified cache; `GOPROXY=off` | nothing itself |
| `toolchain` | base plus every tool the Makefile calls, at the versions in `scripts/tool-pins.sh`, and `ssh-keygen` (Alpine's `openssh-keygen`, not the ssh client or server), which `make test-release-alpha` signs its test tags with | `make build-server build-cli-headless`, `make release-cross PLATFORM=linux/arm64`, `make test`, `make security`, `make deps-check` |
| `integration` | base plus the source, its suites compiled at build time | `make integration-test IT_FEATURE=<feature>`, hardened by `compose.yaml` |

`scripts/tool-pins.sh` is the one pin file: `make docker-build` passes its
values to the Dockerfile as build arguments, the Makefile includes it, and
`make check-tool-versions` holds the `dev` and `gpu` stages' ARG defaults to it and
fails on a tool pin in ci.yml or an assignment in the Makefile, either of
which would be a second pin. Module credentials reach the build only as the
`gomodauth` BuildKit secret (`$(stage-gomodauth)`). In CI the `toolchain`
and `integration-image` jobs, the jobs that build an image, write `GOPRIVATE` and the
`GIT_CONFIG_*` variables to a file under `$RUNNER_TEMP`, pass
it as `MODULE_ENV_FILE` and remove it after
the build; outside CI the recipe reads them from the environment. No layer, no
command line and no log line holds them: the recipe is silent, printing only
which source it used.

**Every job that can print a forge credential masks it first.** The runner
injects the credentials into every job, and the `toolchain`,
`integration-image`, `publish`, `lint`, `lint-gates`, `lint-sweeps`, `image`,
`coverage`, `coverage-merge`, `test-clusterproof`, `coverage-fts`,
`test-tags`, `test-typescript`, `preflight`, `integration-cluster`,
`integration-features`, `integration-standalone`, `fips` and `soak` jobs (and
the rest of `credentialJobs`), each of which runs a make
target, a script, npm or curl, open with "Mask the forge credentials", which
registers each credential value with the runner's log masker before any other
step can print it. `ci-gate` runs only inline steps that print the jobs'
results, and carries no mask. No step
prints the environment. `test/buildgates/ci_logs_test.go` fails when the mask
is not the first step of a job in its `credentialJobs` list, when a ci.yml job
is in neither that list nor `unmaskedJobs` (`ci-gate`, `row`, `signatures`,
`failure-issue`, `queue-sweep`, `deps-bump-dispatch`), when a step prints
the environment, or when ci.yml's `GO_BUILD_TAGS` differs from
`make -s print-build-tags`.

**Findings are reported by path, line and rule only.** The tree scanners
(`make check-publication-bound`, `make check-public-releasable`), `make lint`'s
golangci-lint (`--output.text.print-issued-lines=false`) and actionlint
(`-oneline`) name a finding without quoting the line it is in, so a log never
repeats the value a scanner exists to keep out of the tree.

**ci.yml's `preflight` job picks where a run's movable jobs run**, from the
repository variable `CI_RUNNER_POOL`: `hosted` (the standard GitHub-hosted
`ubuntu-latest` runner), `self-hosted` (the `bigdisk` pool, and
`bigdisk-docker` for a job that needs Docker) or `balanced` (either, by the
backlog of each, within `CI_HOSTED_SHARE`, `CI_SELF_HOSTED_BIGDISK` and
`CI_SELF_HOSTED_BIGDISK_DOCKER`). Any other value, or none, fails
`preflight`. Unless the value is `hosted`, a push to `main` goes to the
main-only runners when `CI_MAIN_RUNNER_LABEL` and
`CI_MAIN_RUNNER_LABEL_DOCKER` are both set. Only a push to `main`, a
same-repository pull request and a merge queue run can reach a self-hosted
runner; a fork's pull request, the nightly schedule and a dispatch always run
hosted. The integration jobs and `test-typescript`, among others, name a
GitHub-hosted runner for every event but a merge queue run, where they can
take a pool; `integration-standalone-arm64` is hosted on every event. A hosted runner is an ephemeral VM
with 4 vCPUs, 16 GB of memory, about 14 GB of free disk and a 6-hour job
limit, exclusive to one job. Larger hosted runners are
not used. The "Free the runner's disk" step runs on the hosted runner alone
(`runner.environment == 'github-hosted'`), never on a shared pool host. Every
other workflow runs on `ubuntu-latest`, except the review jobs in
`code-review.yml` and `code-review-claude.yml` that name a self-hosted label
with a `# self-hosted: <category>: <reason>` comment. No
`if:` splits on `github.server_url` but in `nightly.yml`'s `signal`, which
speaks the Gitea API and never runs on github.com, and in the jobs the test's
`githubOnlyJobs` list pins. Every job has a
`timeout-minutes` of at most 350, under the runner's 360, so a runaway job is
named rather than cancelled unnamed. `test/buildgates/ci_runners_test.go`
fails on any other `runs-on`, a self-hosted label with no such comment or
one a fork's pull request could reach, a disk wipe or a cache restore a pool
host could run, a `server_url` split outside those
jobs, a job with no limit or one over 350, a removed script back in `scripts/`,
an `actions/cache` save on any event but the nightly schedule on `main`, or
off a hosted runner, and a written
`GOMAXPROCS` or `go -p` count; each rule has a fixture mutation that must
redden it. `batch.yml`'s step-level `server_url` splits are exempt.

**The images are built once per run and handed on as artifacts.** Nothing a
job builds survives into another job's VM, so `toolchain` builds the
toolchain image and `integration-image` the integration image
(`make docker-build`; `make -s toolchain-image` and `make -s it-image`
print the tags), then `scripts/ci-image.sh save` writes each image's
`docker save` tar and its image ID, and each job uploads its tar as the
artifact `toolchain-image` or `it-image` (retention one day, compression
level 1, a missing file an error) and outputs `toolchain_image` and
`toolchain_id`, or `it_image` and `it_id`. The upload of `it-image` has a step
time limit of 30 minutes, its second attempt one of 20, and each download of
it one of 10; a transfer that fails or reaches its limit is tried once more,
and a second failure fails the job
(`test/buildgates/ci_it_image_upload_test.go`). Every consumer downloads its artifact
to `$RUNNER_TEMP/<artifact>` and runs
`scripts/ci-image.sh load "$RUNNER_TEMP/<artifact>" "$IMAGE" "$ID"` before its
first stage of that image: the load refuses an image whose ID is not the one
the build job recorded, and removes the tar to give its disk back. The ID
stands in for a digest: a tag can move, an ID cannot. A fork's pull request
takes the same path, because it needs no registry and no write token. No
consumer builds or probes for an image. When the secret `CI_IMAGE_REGISTRY` is
set, a build job on a self-hosted runner also pushes its image to that LAN
registry, and a consumer that has a pull step tries it first: it checks the
pulled image against the build job's ID, and takes the artifact when the pull
fails.

**Only a push to `main` publishes.** The workflow env `CI_PUBLISH` is true on
a push to `main` alone. Under it, and under it only, the `publish` job's
`scripts/ci-image.sh push` tags the image ID the build job recorded (never
the shared content-hash tag, which another run can move on a shared daemon
between the save and the push) as
`ghcr.io/<owner>/go-qrdb-toolchain` or `go-qrdb-ci-it`, at the per-run
`<content-hash>-main-<run id>-<attempt>`, logs in with the run's own `secrets.GITHUB_TOKEN` fed
to `docker login --password-stdin` in a private `DOCKER_CONFIG` it deletes,
pushes (up to `CI_REGISTRY_ATTEMPTS` times, 3 by default, with a linear
`CI_REGISTRY_BACKOFF`, 10 s by default, after each refused attempt, so one
refused blob upload does not fail the job, and a push refused every time
fails it; the login is not retried), checks the pushed tag still names the recorded ID, and prints the digest reference GHCR reported, which `check-ref`
holds to `ghcr.io/<owner>/...@sha256:<64 hex>`; the job outputs them as
`toolchain_ref` and `it_ref` (the main build's images, by digest, for a
developer or a release to pull). The owner comes from the runner's
environment, lowercased, and is named in no tracked file. `publish`
alone has `packages: write`; the build jobs hold read at most, and no consumer reads a `*_ref` output or logs in to a
registry. A refused login or push fails the job with a typed `::error::` line
naming the variable, never its value.

`test/buildgates/ci_image_digest_test.go` holds both rules: the build jobs
save and upload each family's artifact, and `publish` pushes only under
`CI_PUBLISH` with `secrets.GITHUB_TOKEN`; no other job logs in, pushes, pulls or carries
the token, but for the LAN registry hand-off above; every consumer (`digestConsumersWant`: `coverage`,
`coverage-merge`, `coverage-fts`, `fips`, `image`, `integration-cluster`, `integration-features`,
`lint`, `lint-gates`, `publish`, `soak`, `test-clusterproof`, `test-tags`)
needs the build job of its image, downloads each image artifact it uses to
`$RUNNER_TEMP/<artifact>`, loads it with the matching `*_image` and `*_id`
outputs before its first stage of that image, and never builds one; an
integration stage runs with `IT_PREBUILT=1`. A copy of ci.yml with `lint`
reverted to a local build must fail it, and each rule has a fixture mutation
that must redden it. `scripts/ci-image_test.sh` (`make test-ci-image`) runs
the script's save, load, push and `check-ref` paths against a stub `docker`,
the token reaching no command line.

**Self-hosted runners keep CI images for about a day.** A shared daemon keeps
every image a run loaded or pushed, one per content hash and run, until
something removes it. The build jobs' teardown runs
`scripts/ci-image.sh untag`, which removes the run's own per-run tags, and
every job on the self-hosted pool that saves or loads an image ends with an
`always()` step, `make ci-image-prune`, which runs
`scripts/ci-image.sh prune 24` (skipped on hosted runners, which are thrown
away). `prune` removes each go-qrdb CI image tag
(`qrdb-toolchain`, `qrdb-ci-it`, `*/go-qrdb-toolchain`, `*/go-qrdb-ci-it`, and
the tags the image registries leave)
whose newer of creation and last tag time is older than the bound, and keeps
any image a running container uses or a tag of another family names; `load` re-tags the image so a recent
load counts as a use. Prune and the jobs that acquire an image share a
daemon-wide image lock (`scripts/ci-image.sh lock-file`, `CI_IMAGE_LOCK`,
flock): `pin`, `hold`, `save`, `load` and `make docker-build-toolchain` / `docker-build-it` (check,
reuse, pull or build, push) hold it shared, and the make targets refresh a
reused image's tag time under it; `prune` holds it exclusive and removes
nothing while any job holds it, and keeps an image tagged since its check. The
lock file must be one every runner on the daemon's host opens: pool runner
containers share the daemon but not a temp dir, so on a self-hosted runner the
default is on the data array (`$CI_CACHE_ROOT/gh-runner-cache`, else
`$CI_CACHE_ROOT`), and with neither and no `CI_IMAGE_LOCK` prune keeps every
image. `ci_image_id_handoff_test.go` requires the prune step,
after the job's last save or load, under `always()` on self-hosted runners,
with a bound of at most 72 hours.

The consumers, each before its first stage: `lint`, in the PR tier
(`make lint`, and `govulncheck` on a pull request that changes a `go.mod` or
`go.sum`), `lint-gates`, in the PR tier (`make lint-gates`, its own
job), `lint-sweeps`, in the code tier (`make lint-sweeps`: `make vet-tags` and
`make secure-analyzer`, a matrix of the two), the unit-suite jobs, in the code tier, one
suite each: the `coverage` legs and their `coverage-merge`,
`test-clusterproof`, `coverage-fts` and `test-tags`, and
the `fips` legs, which take the toolchain image; `image`, in the code tier
(the build-tag assertion, the builds and, in the full tier, the linux/arm64
release cross-build), which takes the
toolchain image and, in the full tier, the integration image; the
`integration-features` legs and, in the code tier, `integration-cluster`,
which take the integration image, as `integration-standalone` does; and the
soak. The stages are separate jobs because together they outlast one job's limit,
and each job has a limit sized to its own stages (architecture.md, "CI
tiers"). Every job that loads an image first frees the runner's disk ("Free
the runner's disk": the preinstalled .NET, Android, GHC and CodeQL trees it
never uses, and any preloaded image), which leaves room for the image tars
and the stage's build.
Each job then runs each stage in a toolchain container through
`scripts/in-toolchain-image.sh`. That container
holds the job's CPU bound: the job container's cgroup
`cpu.max`, rounded up (`nproc` with no quota; `IN_IMAGE_CPUS` overrides)
and never above `IN_IMAGE_CPUS_MAX` (default 8), becomes `--cpus N`, `GOMAXPROCS=N` and `GOFLAGS=-p=N`, never a hardcoded
number (4 on a hosted runner; `test/buildgates/ci_runners_test.go` fails on a
count written into a workflow), and its memory bound: the job container's
cgroup `memory.max`, or with no limit, as on a hosted runner VM, the host's
memory less 2 GiB for the runner and the daemon (about 13g; 8g when
`/proc/meminfo` cannot say or shows 4 GiB or less; `IN_IMAGE_MEMORY` overrides), becomes `--memory`
and `--memory-swap`, so the stage cannot swap the runner. `CI_CGROUP_PARENT`
(default `ci.slice`) is its cgroup parent, so a shared host's CI slice bounds
all stages together; set empty, the stage has none. `IN_IMAGE_COPY_OUT`, a path inside the checkout, is copied out of the
stage's container once it exits, which is how a coverage leg hands its
profile to the upload. The copy of the checkout into the container has
`IN_IMAGE_COPY_WAIT` seconds (default 240): a shared daemon can accept it and
never finish it, so past the bound it is tried once more in a new container,
and a second time out fails the stage by name. A stage run as another user
(`IN_IMAGE_UID`) owns the checkout's files but not `/src` itself, so its
product goes below a directory the step makes in the checkout first. The jobs
also need the `preflight` job: on a docs-only pull
request, one whose every changed file matches `DOCS_ONLY_PATTERN` (markdown,
or under `docs/`), `lint` runs lint and `lint-gates` the lint gates, both succeed, and
`image` is skipped with the unit-suite jobs and `test-typescript`, the code
tier. On such a run, a
pull request, `toolchain` builds and uploads the toolchain image
and `publish` does not run (architecture.md, "CI tiers").
A push to `main` that changes documentation only is docs-only too: there
`toolchain`, `lint-gates` and `publish` do not run, and `lint` runs without the
image and skips `make lint`. No other event is docs-only. A pull request under
`ci:full` is docs-only only when the repository variable `CI_MERGE_QUEUE` is
`true`. The script copies the checkout into the container rather than
bind-mounting it, so the stage's writes stay off the runner's tree. Its files sit where a host's do:
`/tmp`, which holds `HOME`, go's `$WORK` and every `t.TempDir`, is on the
container's own layer, not a size-capped tmpfs that a full `make test` fills,
and `/dev/shm` is 2 GiB, not Docker's 64 MiB. Build and test run with no
network: the container's own namespace has only loopback, which a one-shot
`--rm` container joining it once the stage has started (granted `NET_ADMIN` and
nothing else) marks multicast-capable and routes `224.0.0.0/4` over before it
exits. The configurator signals its own progress on a marker volume the stage
mounts read-only: it writes `started` when it runs and `ready` once the route
is in place, and the stage's command waits for `ready` and the route,
`MULTICAST_WAIT` seconds at most (default 60) counted from `started`, not from
the stage's own start. A loaded daemon can take minutes to start the
configurator, and a clock counting that wait ran out before the route existed.
Until `started` the stage waits on the script, which retries a failed
configurator once (`ip route replace` makes the retry safe) and on a second
failure exits, removing the stage and the marker volume, and on a clock of its
own, `MULTICAST_START_WAIT` seconds (default 240: two configurator runs, each
allowed 120 s to start on a loaded daemon) from the stage's start, past which
it exits 1, so a stage whose script died before the configurator ran does not
wait forever. So the multicast discovery tests join their group as they do on a
host, nothing leaves the namespace, and no container holds the namespace but
the stage: the holder it replaced slept until the script's EXIT trap removed
it, and every job killed first left one running. The script traps `INT`, `TERM`
and `HUP` as well as `EXIT`, and labels both containers
`qrdb.ci.job=<GITHUB_RUN_ID>-<GITHUB_JOB>`, so a sweep tells a job's leftover
from a live one without guessing by age; `make test-in-toolchain-image` proves
each signal path on a stub `docker`. `make security`'s parts and `make deps-check`, which `scans.yml` runs on `main`, run on the bridge network, because
govulncheck reads the vulnerability database and deps-check asks the module
proxy.

**The Docker integration stack has one network namespace and, by default, no
network** (`test/integration/api/docker-compose.yml`, run by
`make integration-test-standalone`, `-cluster` and `-docker`). Its `netns`
service holds the namespace with `network_mode: none`. The two servers and
the test runner join it with `network_mode: "service:netns"` and talk over
loopback: `qrdbd` on 63001-63005, `qrdbd-shamir` on 64001-64005, and the
runner reaches them at `127.0.0.1:<port>`. Nothing in the stack needs a
network at run time, because the image fetched its modules at build. A
service per bridge attachment gave the host one veth per container start and
stop. On a many-core runner each veth add or remove is a storm of hundreds of
uevents, one per tx and rx queue. The stack now creates no veth. The opt-in
Ollama overlay (`docker-compose.embedding.yml`) pulls its model at run time,
so it gives the holder one bridge attachment, which is one veth for the
stack.

**The stage caches are `actions/cache` entries,** never a stage
container's layer or its `/tmp`. On a hosted runner, `lint`, `lint-gates`,
`image`, `coverage` and `test-tags` restore `$RUNNER_TEMP/ci-cache` (the lint
jobs its `golangci` directory) with `actions/cache/restore`, keyed
`go-<class>-<os>-<toolchain image hash>-<go.sum hash>-<build tags hash>`, where
the class is `lint`, `build` or `cover`. They fall back to the newest entry for
the class and the toolchain image, then to the newest for the class. A job sets
`CI_CACHE_DIR` with `scripts/ci-cache-dir.sh`; `scripts/in-toolchain-image.sh` bind-mounts its
`gobuild` and `golangci` directories as `GOCACHE` and
`GOLANGCI_LINT_CACHE`. A stage with no network keeps the image's own
read-only module cache, so it still proves the image builds offline; a bridge
stage takes a writable copy of it. Only the nightly schedule on `main` saves
an entry (`actions/cache/save` under `CI_CACHE_SAVE` on a hosted runner; a
push to `main` can run on a self-hosted pool, whose caches live on
the CI_CACHE_ROOT directory (runner host env file); the combined `actions/cache` action, which saves on
every event, is refused), so a pull request reads `main`'s cache and never
writes one; GitHub evicts the least recently used
entries past the repository's 10 GB. One job or leg saves each class (`lint`,
the `rest` leg of `coverage`, leg 1 of `test-tags`), so legs never
race to save one entry. Off CI, with `CI_CACHE_DIR` unset, the caches are
named volumes on the developer's daemon, `<prefix>cache-<class>-{gobuild,golangci,gomod}` (`CI_CACHE_CLASS`: `pr` by
default, `mq` or `main`);
`CI_CACHE=off` mounts none. The build cache also holds `go test`'s result
cache: `make coverage-leg` leaves out `make test`'s `-count=1`, so a package
unchanged since a passing `main` run replays that result and its coverage
profile, and the packages `scripts/coverage-merge-subprocess.sh` covers run
in the Makefile's `COVER_SUBPROCESS_LEG` (`powerloss`), beside that leg's bulk
run rather than after it, at most `COVER_SUBPROCESS_JOBS` (2) at a time.

The image scan is not part of `ci.yml`. `scans.yml` (the nightly schedule or a
dispatch, on `main` only) builds the integration image, saves it to
`it-image.tar` and runs `make trivy-image TRIVY_IMAGE_INPUT=it-image.tar`,
which fails on a fixable HIGH or CRITICAL
finding; the step then removes the tarball.
It takes two image-only flags:
`--ignore-unfixed`, because a base image carries advisories with no fixed
package, and `--skip-dirs` over the image's Go module cache, `/gomodcache`,
whose third-party
releases, fixed by `go.sum`, carry their own doc examples and test-fixture
keys; a secret in the image's own layers still blocks. It keeps
`--skip-db-update` behind the database-age certification, so a stale database
fails. `make trivy` (trivy fs) and `make security` never take
`--ignore-unfixed`.

`make deps-check` (`go run ./scripts/depscheck`) is the latest-version check:
every direct requirement of every
tracked module is at its latest release, or its `go.mod` require line carries a
`//` comment saying why it is held. An unheld upgrade published less than seven
days ago is
reported and does not fail the check, since no one could yet have
adopted it; one seven or more days old fails, and one whose time is unknown
is treated as old. A module whose lookup fails, offline or without credentials,
fails the check: the question was not answered. The target also runs
`govulncheck` (`-vuln`) and fails a required module at a version it reports
vulnerable.
`ci.yml` does not run it: `scans.yml` runs it on `main`, from the nightly
schedule or a dispatch, and the daily `deps-bump.yml` runs it on its bump.
`go test -count=1 ./scripts/depscheck` (`make test-deps-check`, a lint gate)
tests the tool.

### Per-run integration images

A Docker integration run has its own compose project and runs the integration
image under its own tag, `go-qrdb-int:$(INT_PROJECT)`. `make integration-image`
builds the image, or takes the loaded one with `IT_PREBUILT=1`, and adds that
tag. The stack's `qrdb-bin` service then compiles `qrdbd` and `qrdb` once per
run into a volume of the project. The teardown removes the per-run tag and
keeps the image under its own name.
A shared tag would let two runs on one host move it between each other's
tagging and `up`, so a run could test another tree. The compose files require
the tag (`${QRDB_INT_IMAGE:?...}`) and refuse every command without it, `down`
included, so a stack is always driven through `make`; to tear one down by hand,
run `make integration-down INT_PROJECT=<project>`. The devcontainer keeps
its own stable `go-qrdb-dev:latest`.

`INT_PROJECT` defaults to `qrdb-int-<host>`, and in CI to
`qrdb-int-<host>-<run id>-<attempt>-<feature>`, the feature being that of the
`integration-test-<feature>` or `integration-down-<feature>` goal. The host
alone is not an identity: a runner that runs jobs on the host gives them all
its hostname. Each feature goal, and each attempt of it, owns its project,
image tags and teardown;
`test/buildgates/integration_job_names_test.go` derives the names for every
feature on one host and fails when two match. The standalone jobs in `ci.yml`
set `INT_PROJECT` themselves, and the per-feature legs below use `IT_PROJECT`.
Outside CI, two concurrent runs on
one machine still need distinct `INT_PROJECT` values.

### Per-feature integration jobs

CI runs the self-spawned integration suites (`test/integration`, no
Docker) as `integration-features` in
`.github/workflows/ci.yml`: a matrix of legs, each a `group` of features. An
`include` entry carries a literal `group:` name, which also names the job
`Integration (<group>)`, and a literal `features:` list, a space-separated
list handed to the step as `IT_FEATURES`; a feature split by test name
appears in the list as `<feature>:<leg>`. Each leg runs
`make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image IT_PROJECT="$IT_PROJECT" IT_PREBUILT=1`.
That target runs `make integration-test IT_FEATURE=<feature>` for each feature
in the list, one after another, with `make -k` semantics: a failing feature
does not stop the rest, each prints `==> integration-test-features: PASS|FAIL
<feature> <seconds>s` as it ends, a summary repeats every line and names the
failing features, and the leg fails if any failed. A name that is not a
feature with integration tests is a FAIL, not a zero-test pass. On a host,
`make integration-test-features IT_FEATURES="<feature> ..."` (the default
`IT_FEATURES_IN=host`) runs the same loop over `make integration-test-<feature>`.
The loop is the Makefile's, not the workflow's, because the integration image
has no `make`; each feature is its own `compose run` in it.

`make integration-test IT_FEATURE=<feature>` runs on the integration image
(`build/docker/devcontainer/Dockerfile`, stage `integration`: the run-time
packages, the compiled dependencies and the source) that the
`integration-image` job built and the leg pulled from the CI registry or loaded
from the `it-image` artifact, its ID checked ("The CI image", above). That target
runs the feature's selection, the
same one `make integration-test-<feature>` runs on a host, inside the hardened
`integration` service of `build/docker/devcontainer/compose.yaml`: read-only
root filesystem, every capability dropped, `no-new-privileges`, `/tmp` (also
`HOME`) an anonymous volume on the daemon's disk, removed with the container,
no network, and `GOMAXPROCS` Go's default, the container's CPU limit (the
compose service takes `IT_GOMAXPROCS`, empty unless a caller pins one). The suites run without `-race` (the
Makefile's `INT_GOTEST`): race detection is the unit suites' job, which keep
it, and under `-race` the multi-node clusters cost several times the CPU and
wall time. Within a leg, `-parallel` is the Makefile's `INT_PARALLEL`, 5,
one per transport: a single-node test whose daemon shares no port or path
with another calls `t.Parallel()`, and a per-protocol test whose subtests
each need a fresh daemon (an init, seal or drain is one-shot) runs those
subtests in parallel, while a per-protocol test whose subtests are
independent shares one daemon across every transport. The legs run in
parallel, each under its own `timeout-minutes: 120`, and
`feature_jobs_gate_test.go` refuses a higher limit or none. The longest legs
measure about 10 minutes on the hosted runners. `GOMAXPROCS` reaches `go test`, the harness's `go build` and every
spawned qrdbd through the compose `integration` service. The per-feature
`go test` sets no `-p`. The selection's per-package budget is
`GOTEST_TIMEOUT`, 30 minutes. A
feature whose `features.mk` entry is empty is in no leg: it would run zero
tests and pass. `fail-fast` is `false`, so one red leg does not cancel the
others.

A leg pays its setup (the checkout, the credential mask, the disk cleanup, the
image download and load, and the teardown) once, so grouping several small
features in one leg spends fewer runner slots than one leg per feature, while
the run's wall time is its slowest leg. A feature whose tests outlast a leg's
share is split by test name: the Makefile's `IT_LEGS_<feature>` lists its
legs, `IT_LEG_<feature>_<leg>` the tests a leg runs, and the leg `rest` takes
every test no other leg names, so a new test needs no edit. `make -s
print-integration-legs` prints the split. A split leg runs under the compose
project `$(IT_PROJECT)-<feature>-<leg>`, an unsplit feature under
`$(IT_PROJECT)-<feature>`.

`clustering` and `cluster-verification`, the multi-node suites, run in
`integration-cluster`, a code-tier matrix of five legs in parallel
(`clustering:roll-forward`, `clustering:upgrade`, `clustering:membership`,
`clustering:rest` and `cluster-verification`), with the feature legs' steps,
its own 120-minute limit and the `-cluster-<group>` compose project, so a pull request that changes code forms a Raft cluster before it merges.

Each leg names its own compose project, `IT_PROJECT`, from the run, the
attempt and the group, under the `qrdb-ci-` prefix. The image is the
opposite: every leg of a run runs the one image `integration-image` built,
`qrdb-ci-it:<hash>` (`make -s it-image`), whose hash covers the build
arguments that change the image and the build context (the commit's tree,
plus, on a dirty checkout, the diff and the untracked files `.gitignore` does
not exclude). With `IT_PREBUILT=1`, `make integration-test` builds nothing: it
requires `IT_IMAGE` (that tag, or in CI the image's ID) on the daemon and
fails, naming `scripts/ci-image.sh load`,
when it is not there. So a leg never runs a tree it built itself.

Each leg runs, after the checkout, "Mask the forge credentials", which
registers every `GIT_CONFIG_*` value, and the token inside any URL among
them, with `::add-mask::` before any step can print one; "Mask the LAN
addresses" (`scripts/ci-mask-lan.sh`); "Free the runner's disk", on a hosted
runner; on a self-hosted runner, a pull of the image from the CI registry; when
nothing was pulled, the download of the `it-image` artifact to
`$RUNNER_TEMP/it-image`, with one retry;
`scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"` with
`IMAGE` and `ID` bound to `integration-image`'s `it_image` and `it_id`. The
load step hands the verified image ID (never the tag, which another job on a
shared daemon can retag) on as `IT_IMAGE`. Then come
`make integration-test-features ... IT_PREBUILT=1`, the leg's features;
and, under `if: always()`, `make docker-down-it`, which removes the
leg's project and each of its features' projects and never the image. A
self-hosted runner then prunes old CI images (`make ci-image-prune`). No workflow runs `docker compose`
itself (`integration_image_tag_test.go`); `feature_jobs_gate_test.go`
requires those steps in that order, the mask and the disk cleanup running no
`make`, the toolchain artifact or image never standing in for the
integration one, no rebuild in place of the load, the project name, and the
`always()`. A hosted runner VM is the job's alone and ends with it; a
self-hosted runner's daemon is shared, which is why the leg runs the image by
its verified ID. A last step there, `make ci-image-prune`, removes CI images not
built or tagged for 24 hours.

A feature that selects nothing says so and passes, before any image is built,
as `integration-test-<feature>` does. On a host, `make integration-test-<feature>`
and `make integration-down-<feature>` still run a feature without Docker;
`integration_job_names_test.go` holds those two goals to one set of names.

The union of the legs' features and `integration-cluster`'s legs' features is
`make -s print-integration-features`, each feature in exactly one leg (a split feature in one leg per part). Matrices are written
literally, so a reviewer reads the
legs in the diff, and ci.yml spells the features out and `test/buildgates/feature_jobs_gate_test.go` fails on a feature
no leg runs, a feature two legs run, and a listed name the Makefile does not print,
naming the feature and the edit that fixes it. A new test needs no matrix
edit; a new feature needs its name in some entry's `features:` list, and a
feature that loses its last file is deleted from it.

`make integration-test-<feature>` is the Makefile's `integration-test-%`
pattern rule, and GNU make prefers an explicit rule to a pattern rule. An
explicit target named for a feature therefore hides that feature's selection,
from `make integration-test-features` on a host and from anyone typing the target, which is why the Docker RAG run
with the Ollama sidecar is `integration-test-rag-ollama`.
`test/buildgates/feature_target_shadow_test.go` (in
`make check-integration-feature-coverage`) fails when any `features.mk` feature
has an explicit rule of its own. Give a new Docker or opt-in target a name that
is not a feature's.

`ci-gate` needs the job once. A matrix job's `needs.<job>.result` is the
aggregate over its legs, `failure` when any leg fails, so one failed leg turns
the gate red; `ci_tiers_test.go` runs the gate's script with a failed, a
cancelled and a skipped leg. The job is in the full tier (architecture.md, "CI
tiers"): every leg shares its full-tier `if:`, so a pull request
that is a draft or changes only docs or only the web console, a docs-only push
to `main` or a `workflow_dispatch` off `main` skips them together and `ci-gate` excuses that skip. Any other push to `main` runs
all of them unless a merge-queue run already passed on the same commit; the
merge queue, the nightly schedule and a dispatch on `main` run all of them. A
pull request runs them only with the `ci:full` label
and a changed integration path.
No leg starts before `integration-image` and `preflight` have passed: the job
needs those two, as do `integration-standalone` and `integration-cluster`,
and not `test-typescript` (which needs only `preflight`; `ci-gate` still needs it), `lint`, `lint-gates`, `image` or the unit-suite jobs, so the legs start once the integration image is built and run beside
those jobs' checks; `ci-gate` still fails the run on any red check. The label goes on once, when the pull
request is green on the PR tier and ready to merge (architecture.md, "CI
tiers").

The `row` job (one SPEC row per pull request) is in `ci-gate`'s needs as a `pull` job: it runs on a ready pull request
only, and `ci-gate` excuses its skip off `pull_request` alone. It passes a
pull request whose head branch is `row/<n>-*` when issue #n is named in a
`docs/SPEC.md` table row on the base commit (a ROADMAP.md mention does not
count), one labelled `ci`, `main-fix` or `std`, or one from a `merge-train/`
branch; anything else is red. It reads the base, never the head, so a row
lands in SPEC through its own docs pull request first.
`.github/workflows/testdata/row-job-tests.py`, run in preflight, holds the
cases.

Each leg runs on its own GitHub-hosted `ubuntu-latest` runner, as the
standalone job does. In a merge-queue run both take the runner `preflight`
picks, which can be self-hosted.
Load on a runner breaks a 3-node cluster's elections and a CLI call's
10-second deadline first; a hosted runner VM runs one job, so the load there
is the leg's own. The selection runs
`go test -timeout=30m` per package, under the job's limit, so a hung test
still dumps its goroutines.

Raft timing is not part of any budget. qrdbd takes no election, heartbeat or
tick setting from configuration: the values are code defaults
(`pkg/cluster/raft_tuning.go` and go-quicraft's), so CI cannot select a slower
profile.

### FIPS 140-3 legs

The `fips` job's legs are `make -s print-fips-legs`, the Makefile's
`FIPS_LEGS` (run it for the current list; the shard `make -s print-fips-build-leg` prints (`shard-1`) also builds every package against the FIPS module (`go build ./...`) before its tests), which together run every
test of `make test` and `make test-sdk` once on each of two modules, the
release's pinned `v1.26.0` and `latest`, without `-race` (the
`coverage` legs run every package under race). Sharded, never narrowed:
`pkg/server` and `sdk/go/node` run split by
test name with their unit legs' filters on shards of their own
(`FIPS_SHARD_<shard>`), and every other package runs whole, dealt by measured
time (`FIPS_WEIGHTS`) to the least loaded of the other shards. Every shard's `timeout-minutes` is its matrix entry's `minutes`,
120, and go test's per-package budget is that less 5 minutes, so a runaway
package is named before the shard is killed.
[barrier-seal/engineering.md](../barrier-seal/engineering.md#the-fips-140-3-job)
has the split.
The unit legs still split `pkg/tenant`, `pkg/seal`, `pkg/server` and
`sdk/go/node` by test name over two legs: the first selects tests with `go test -run` (the
Makefile's `UNIT_RUN_<leg>`), the second skips what the first selects
(`UNIT_SKIP_<leg>`, `-skip`), and `test/buildgates/fips_split_test.go` fails
when a top-level test of a split package runs in no unit leg or in two.

### linux/arm64 before the RC

The release publishes linux/arm64 binaries, plain and FIPS (`make
release-cross PLATFORM=linux/arm64`, CI's full tier). One CI job runs on
arm64, `integration-standalone-arm64` (full tier, not a required check), which
runs `make integration-test-standalone`; no CI job runs the unit tests on arm64
or runs a shipped binary. Three steps close that gap:

- `make test-cross PLATFORM=linux/arm64` compiles and links the unit and
  integration test binaries of the root module, the Go SDK (`sdk/go`) and
  `test/clusterproof` for linux/arm64, plain and FIPS, and runs none. The
  other nested modules (`test/performance/*`, `test/vanguardprobe`,
  `sdk/go/gorm/conformance`) are out: no release test target runs them. It
  needs no arm64 host. No CI job runs it, so a
  change touching arch-specific code runs it by hand. Its own behaviour is
  pinned by `make test-test-cross` (in the lint gates, so CI runs it): a
  recording stub `GO` checks the three modules, both variants, their tags
  and environment, `-exec /bin/true`, the refusal of a missing or malformed
  `PLATFORM`, and that a failed compilation fails make and stops the rest.
- Once before the RC, the integration suite runs on a linux/arm64 host, from
  a clean checkout of the RC candidate commit:

  ```sh
  make test-cross PLATFORM=linux/arm64 && make release-cross PLATFORM=linux/arm64 && make release-smoke PLATFORM=linux/arm64 && make integration-test
  ```

  `make integration-test` builds the integration image for the host's
  architecture and runs every self-spawned qrdbdharness suite
  (`./test/integration`) in it. A failure blocks the RC like a red `main`.
  The run is recorded in `docs/release/readiness.md`: the host's
  architecture, the commit, the date and each target's result.
- `make release-smoke PLATFORM=linux/arm64` (`scripts/release-smoke.sh`)
  runs the four published arm64 binaries natively from `dist/`: `<file>
  version` must exit 0 and print the build's version and the commit's time, the plain ones with
  `GODEBUG` unset and the FIPS ones under `GODEBUG=fips140=only`, so the Go
  FIPS module's integrity self-test runs on arm64. `make integration-test`
  runs binaries the harness builds from source with cgo, and
  `check-release-artifacts` only reads headers, so release-smoke is the one
  step that executes what ships. A foreign binary cannot run natively, so it
  refuses a `PLATFORM` that is not the host's. `make test-release-smoke` (a
  lint gate) pins it with stub artifacts.
### Release SBOMs

The release's SBOMs come from `scripts/sbom`, run by
  `scripts/release-assets.sh`. `make sbom` writes one for each binary, tarball
  and Go module into `dist/`; `make sbom-image` writes the image's into `bin/`
  (`IMAGE_SBOM_DIR`), because the Release workflow builds the image in a job
  of its own, which hands the file to both reproducible builds. CI's two builds
  have no image: `make sbom-image-standin` writes a file of that name from a
  server tarball, never for a release. `make
  release-assets-check` fails when an artifact has no SBOM, when an SBOM is
  not CycloneDX, or when it names another build's SHA-256.
  `test/buildgates/release_assets_test.go` pins those refusals, and that a new
  `go.mod` gets an SBOM. They are not signed yet.

### Cluster stage, locally

`make integration-test-cluster` runs the whole `test/integration` package in
one compose container, for a local run; `ci.yml` does not run it (the batch
workflow's `soak` job, below, loops it). The suite is serial
(`-p 1`, `-parallel 1`), so its run time is the sum of its tests. The Makefile
sets its budget:

| Makefile variable | Default | Applied as |
|---|---|---|
| `CLUSTER_CPUS` | `8` | `cpus:` on the `integration-tests` compose service (docker `--cpus`), lowered to the docker host's CPU count when the host has fewer. A whole number; `0` is no cap |
| `CLUSTER_MEM_RESERVATION` | `8g` | `mem_reservation:` on the same service (docker `--memory-reservation`): a soft floor under host memory pressure, never a limit that kills a test |
| `CLUSTER_PARALLEL` | `1` | `go test -parallel`. The stage already runs `-p 1` over one package, so this bounds the tests that call `t.Parallel`, which would otherwise boot several daemons at once |
| `INTEGRATION_RUN` | empty | a `-run` expression narrowing the stage; empty runs every test |
| `INTEGRATION_GO_TIMEOUT` | `100m` | `go test -timeout` for the package, read by the `integration-tests` compose service, so a hung test still dumps its goroutines |

The budget is on the compose service: that container holds the `go test`
process and every qrdbd and qrdb process the tests spawn, and under the CPU cap
each of those Go processes sizes `GOMAXPROCS` to the cap. The other compose stages
leave the budget variables unset, which docker reads as no limit.

`CLUSTER_CPUS` is an upper bound, not a requirement. dockerd refuses a
`--cpus` above the CPUs it has ("range of CPUs is from 0.01 to 4.00"), so a
fixed 8 would not start the container on a 4-CPU host and the stage would run
no test.
`scripts/cluster-cpus.sh` reads the daemon's own count (`docker info` NCPU,
the figure dockerd checks against, not the calling container's `nproc`),
applies the smaller of the two and logs both:

```
cluster-cpus: capping the cluster stage at 4 CPUs (CLUSTER_CPUS=8, docker host has 4)
```

A daemon whose count cannot be read fails the stage rather than running
uncapped. Nothing else assumes 8 CPUs: `CLUSTER_PARALLEL` is 1 regardless, and
`INTEGRATION_GO_TIMEOUT` is sized for a 4-CPU budget. `make test-cluster-cpus` (Lint) runs the script against a stub
docker for the lowering, the pass-through and every refusal.

### Batch workflow

`.github/workflows/batch.yml` is long-running CPU work that never gates a
merge: it is `workflow_dispatch` only and runs on GitHub-hosted
`ubuntu-latest`.
Dispatch it on `main` after a merge:

```
POST /repos/{owner}/{repo}/actions/workflows/batch.yml/dispatches
     {"ref":"main","inputs":{"jobs":"all"}}
```

`jobs` picks `all`, `fuzz`, `race-full`, `soak` or `bench`; `fuzztime`
(default `20m`) and `soak_minutes` (default `60`) size the long jobs.

| Job | Runs |
|---|---|
| `fuzz` | every `Fuzz*` target in the root module under the workflow's `FUZZ_TAGS`, each for `fuzztime`, over eight shards |
| `race-full` | `./pkg/...`, `./cmd/...` and `./test/buildgates/...` under the workflow's `RACE_TAGS` with `-race -count=3` |
| `soak` | `make integration-test-cluster` in a loop for `soak_minutes`, then `make integration-down` under `always()` |
| `bench` | every benchmark under `./pkg/...` and `./cmd/...` with the tags in the workflow's `BENCH_PKGS`, `-benchmem -count=5` |

A defect is reported on a log line that starts with `BATCH-FINDING` — a fuzz
crasher (with its new corpus file), a data race or a failing test in any of
the three race runs, or a failed soak iteration. The `fuzz` and `soak` jobs
upload their logs as artifacts when they fail; `race-full` uploads none, so its
findings are in the job log. The bench job always uploads `bench-<sha>.txt`; a
regression is found by comparing it with the previous dispatch on `main` using
`benchstat`, since a run cannot read another run's artifact.

## Integration Target

Run `make integration-test-release` for this feature. The target intentionally selects zero Go integration tests because release is a tag/workflow process; the coverage accounting row is `test/integration/COVERAGE.md` under `release`.
