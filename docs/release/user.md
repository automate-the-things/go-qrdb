# Release — User guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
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

## One-time setup (repository owner)

**None, beyond ordinary write access.** There is no release bot, no dedicated
signing key and no secret to provision: the project agent cuts a release with
its own existing git identity, the one that already signs every other commit
on `main`. The one thing worth protecting deliberately:

### The public-releasability rules

`make check-public-releasable` keeps the private development fleet's values
out of every tracked file. Those values are the rules themselves, so they are
not in this repository either: the gate reads them at run time from an
untracked pattern file and fails, naming where it looked, when there is none.
It looks in this order:

1. the file named by `PUBLIC_RELEASE_PATTERNS_FILE`;
2. `../handbook/software/conventions/public-release-patterns`, in the handbook
   checkout beside this repository;
3. `$XDG_CONFIG_HOME/go-qrdb/public-release-patterns` (`~/.config/...` when
   `XDG_CONFIG_HOME` is unset).

To run the gate yourself, from the repository root:

```
PUBLIC_RELEASE_PATTERNS_FILE=/path/to/public-release-patterns make check-public-releasable
```

`make release-alpha` runs this gate before anything else, so a release cannot
be cut without the pattern file or with a hit.

The file is line-oriented. Blank lines and `#` lines are ignored; every other
line is `<class>[/i] <ERE>`, where the class is `lab-address`, `lab-host` or
`owner-path`, `/i` matches case-insensitively, and the ERE is POSIX extended.
Every class needs at least one rule. For CI, store the file's content as the
Actions secret `PUBLIC_RELEASE_PATTERNS`; the `preflight` job writes it to a temp file
for the one step that reads it.

| Name | Kind | Value |
|---|---|---|
| `PUBLIC_RELEASE_PATTERNS` | Actions secret | the pattern file's content |

The same gate refuses any tracked file that is a compiled executable, whatever
its content. It recognises them by their leading bytes: ELF, Mach-O (thin or
fat) and PE. A binary built in place, such as `go build` run inside a `cmd/`
directory, carries whatever the build machine wrote into it. Untrack it with
`git rm --cached <path>` and ignore its path. An executable that must be
tracked on purpose is listed by exact path, with the reason, in
`EXECUTABLE_EXEMPT` at the top of `scripts/check-public-releasable.sh`. The
list is empty. Other binaries, such as images and test fixtures, are scanned
like any other file.

## Running CI's stages yourself

CI runs its stages in the image built from `build/docker/devcontainer/`, at
the commit under test. The same targets run it anywhere Docker with BuildKit
is available; nothing is installed on the host.

| Command | Does |
|---|---|
| `make docker-build` | builds the `toolchain` and `integration` stages, with the versions in `scripts/tool-pins.sh` |
| `make -s toolchain-image` | prints the toolchain image's tag |
| `make docker-run CMD='make test'` | runs one command in the toolchain image, this checkout bind-mounted, as your uid, with no network |
| `make integration-test IT_FEATURE=<feature>` | runs one feature's integration suites in the hardened integration container; without `IT_FEATURE`, all of them. It builds the image first; with `IT_PREBUILT=1` (as CI passes, after loading `docker-build`'s artifact) or a digest `IT_IMAGE` (`...@sha256:<hex>`) it builds nothing and requires that image already on the daemon |
| `make docker-down-it` | removes an integration run's stack (`IT_PROJECT`) and keeps the image, which later runs of the same tree reuse |
| `make -s it-image` | prints the integration image's content-addressed name, `qrdb-ci-it:<hash>` (`IT_IMAGE`) |
| `make deps-check` | fails when a direct requirement is behind a latest release at least seven days old with no reason in its `go.mod`; a younger release is reported, not failed |
| `make licence-check` | fails when a resolved Go or npm dependency has a licence `docs/licence-allowlist` does not allow, or one the check cannot identify; an exception there names the owner ruling that approved it |

To raise a tool, change its line in `scripts/tool-pins.sh`, the only copy of
the pin; `make check-tool-versions` fails when ci.yml or the Makefile carries
a second one. To hold a module below its latest release, put the reason in a `//`
comment on its `require` line, or on the comment line directly above it.

## Cutting a release

**Every green push to `main` is released as an alpha without a hand step.**
When CI passes on a push to `main`, `.github/workflows/release-on-push.yml`
tags that commit with the next PATCH `-alpha` version after the highest `v*`
tag (or `VERSION`, if that is higher), tags the lockstep modules with it, and
dispatches the Release workflow on the tag. The result is a pre-release with
the [release artifacts](#release-artifacts) and the container image
`ghcr.io/<repository owner>/go-qrdb:<version>`. A commit that already carries
a `v*` tag is not tagged again, and no tag is ever moved. These tags are
annotated by `github-actions[bot]`, not signed by an operator; cut a release
by hand, as below, for a version that should carry its own changelog section
and signed tags.

1. **Prepare it as a change.** On a branch from `main`, run `make
   changelog-assemble VERSION=0.22.0-alpha`. It moves every `changelog.d`
   fragment, and any entry still under `[Unreleased]`, into a new
   `## [0.22.0-alpha] - <UTC date>` section grouped by Section, writes
   `VERSION` without the `v`, deletes the fragments, and runs
   `check-version-reconciled`. Commit the result as one commit. Pre-1.0,
   breaking changes bump MINOR. Land the commit on `main` through review; it
   must be signed.
2. **Once CI is green on that commit, run `make release-alpha
   VERSION=v0.22.0-alpha`** from a clone whose `HEAD` is exactly that commit.
   It creates the three signed tags and pushes them together in one atomic
   push. This is the whole release action — nothing else to dispatch. If
   release-on-push has already tagged the commit with that version,
   `release-alpha` refuses with `tag ... already exists` and the release is
   already under way; if `release-alpha` tagged it first, release-on-push sees
   the tag and does nothing.
3. **Watch the Release workflow.** The tag push just started it. It
   re-validates the tag, VERSION and CHANGELOG, re-runs the build/lint/test
   gate against the tagged tree, pushes the container image, builds the release
   assets, and publishes the release notes with the assets attached. If it
   fails, the tags are already published and immutable: diagnose from its
   logs, repair the cause, and release the next PATCH version. Never move or
   delete a tag.

## When a tag has no release

If a "Release on push" run fails after it pushed its tags, the version is
tagged but has no release, and the next push to `main` takes the next version.
Re-run the failed run. It creates no new tag: it starts the Release workflow
for the tag it already pushed, and does nothing if that tag has a release or a
Release run is queued or in progress.

If the run can no longer be re-run, start the Release workflow by hand. First
check that the tag has no release and no Release run under way, because a hand
dispatch does not check:

```
gh release view v0.59.2-alpha
gh run list --workflow release.yml --branch v0.59.2-alpha
gh workflow run release.yml --ref v0.59.2-alpha
```

`--ref` must name the root `v*` tag; a dispatch on a branch fails in `validate`.
If the Release run itself started and failed, see
[When the Release workflow refuses](#when-the-release-workflow-refuses).

## When `release-alpha` refuses

Every refusal before the push leaves nothing behind, so fixing the cause and
re-running the command is the whole recovery. The most common refusals:

| Message mentions | Cause |
|---|---|
| `CHANGELOG.md does not carry` | the release section is missing or not the newest one |
| `tag ... already exists` | this version was already released; bump `VERSION` |
| `not in lockstep` | a published tag set is already skewed; repair that first |
| `does not resolve standalone` | a nested module's `go.mod` or `go.sum` does not match its sources; run `GOWORK=off go mod tidy` in it. CI's `make check-mod-tidy` should have caught this first |
| `carries no SSH signature` | the `VERSION` commit on `main` is unsigned |
| `VERSION on HEAD names X, not Y` | the VERSION/CHANGELOG bump is not merged; make it with `make changelog-assemble`, merge it, then release |
| `is not what ... main holds` | the commit being released is not exactly the remote's `main` |
| `releases are cut from main` | the checkout is not on the `main` branch |
| `working tree not clean` | the checkout has uncommitted or untracked changes |
| `is coming from the ENVIRONMENT` | a release variable came from the environment (`make -e`); pass it on the command line |
| `fetches from [...] but pushes to [...]` | the remote's fetch and push URLs differ; point both at the same place |

## When the Release workflow refuses

Every refusal here runs after the tags are already published and immutable —
it cannot roll anything back. Diagnose from the failing job's log and release
the next PATCH version rather than trying to retarget the tag:

| Job | Typical cause |
|---|---|
| `validate` | the tag, VERSION or CHANGELOG drifted from what `release-alpha` checked locally (should not happen if it ran to completion), or a lockstep tag never arrived in ten attempts, three seconds apart |
| `gate`, `gate-sweeps`, `gate-tags`, `coverage`, `coverage-merge` | the tagged tree fails a build/lint/test check that passed on `main` moments earlier — investigate the runner and the checkout before assuming the code regressed; a `coverage` leg's failure names its leg, and `coverage-merge` fails on the repo-wide total or a package below its baseline |
| `image` | the image failed to build, its history or configuration carries a cache address, or the registry refused the push |
| `publish` | a release asset failed to build (nothing is published), or the forge's releases API rejected the request (for example, a release for this tag already exists) |

## Release artifacts

Each release carries these files, `<v>` being `VERSION` (for example
`0.49.0-alpha`):

| File | What it is |
|---|---|
| `qrdbd-<v>-linux-amd64` | the server, x86-64 |
| `qrdbd-<v>-linux-amd64-fips` | the server, x86-64, the FIPS artifact |
| `qrdbd-<v>-linux-arm64` | the server, 64-bit Arm (for example a Raspberry Pi 4) |
| `qrdbd-<v>-linux-arm64-fips` | the server, 64-bit Arm, the FIPS artifact |
| `qrdb-<v>-linux-amd64`, `-linux-amd64-fips`, `-linux-arm64`, `-linux-arm64-fips` | the headless `qrdb` CLI, the same four ways |
| `SHA256SUMS` | the SHA-256 of every binary above |
| `go-qrdb-server-<v>-linux-amd64.tar.gz`, `go-qrdb-server-<v>-linux-arm64.tar.gz` | the plain `qrdbd` and `qrdb` with a standalone in-memory configuration (`qrdb.yaml`), `LICENSE`, `LICENSE-COMMERCIAL.md`, `NOTICE` and a `README`; start it with `./qrdbd start --config qrdb.yaml` |
| `go-qrdb-sdk-<v>.tgz` | the TypeScript SDK as an npm package |
| `<file>.cdx.json` | the SBOM of each binary, tarball and npm package above |
| `go-qrdb-module-<v>.cdx.json`, `go-qrdb-module-<directory>-<v>.cdx.json` | the SBOM of the root Go module and of each nested one, `/` in its directory written `-` |
| `go-qrdb-image-<v>.cdx.json` | the SBOM of the container image |
| `<file>.sha256` | the SHA-256 of each file above except `SHA256SUMS` |

The FIPS artifact:
Built on the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its approved mode.
The certificate lists the configurations NIST tested. A platform outside them
is not part of the validation.

Every binary is statically linked (no cgo) and built with the default feature
set (`make -s print-build-tags`) plus `gms_pure_go`. Because of that tag, the
MySQL `REGEXP` family (`REGEXP`, `RLIKE`, `REGEXP_LIKE`, `REGEXP_REPLACE`,
`REGEXP_SUBSTR`, `REGEXP_INSTR`) uses Go's RE2 syntax rather than ICU's:
backreferences and lookaround are refused. A binary built from source with
`make build-server` keeps ICU and needs the ICU shared libraries on the host.
The desktop `qrdb` client is not a release artifact.

To verify a download, put it beside `SHA256SUMS` and run:

```
sha256sum --check --ignore-missing SHA256SUMS
file qrdbd-<v>-linux-arm64          # ELF 64-bit LSB executable, ARM aarch64, statically linked
go version -m qrdbd-<v>-linux-arm64 # build settings: GOARCH=arm64, CGO_ENABLED=0
./qrdbd-<v>-linux-arm64 version     # version and commit match the release tag
```

In a checkout, `make release-smoke PLATFORM=<host platform>` runs the same
`version` check over every artifact of that platform in `dist/`, the FIPS
ones under `GODEBUG=fips140=only`.

`go version -m` on a `-fips` binary also lists
`GOFIPS140=v1.26.0-cd900eea`; on a standard one it lists no `GOFIPS140`. A FIPS binary
selects the module at build time; the enforcement level is still the
operator's, `GODEBUG=fips140=only` at run time, as
[barrier-seal/architecture.md](../barrier-seal/architecture.md#fips-140-3-mode) explains.

To build the binaries locally, run `make release-artifacts`; to build one
platform, `make release-cross PLATFORM=linux/arm64` ([cli.md](cli.md)).

### Software bills of materials

Each SBOM is a CycloneDX 1.6 JSON file that lists the dependencies of one
artifact with their versions and licences. The release build writes it from the
artifact it has just built: a binary's from the build information Go linked
into it, a tarball's from the binaries it holds, the image's from its
filesystem (the Go binaries and the Debian packages), a Go module's from what
the module resolves, and the npm package's from the SDK's lock file. An SBOM
beside a file names that file's SHA-256, so the two can be matched.

**The SBOMs are not signed.** Their `.sha256` files detect a damaged download,
not a replaced one.

`make release-assets` builds every file above. It needs the image's SBOM
first, so run `make docker-build-release` and `make sbom-image` before it;
`make sbom` alone rewrites the SBOMs of what is already in `dist/`.
