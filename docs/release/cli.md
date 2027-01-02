# Release — CLI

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

The release surface is `make` targets. `qrdb` and `qrdbd` have no release
commands.

## `make release-alpha VERSION=vX.Y.Z-alpha`

Cuts a release. **Run by hand**, by the project agent, any time CI is green
on `main` (release-versioning.md §1a). There is no workflow to dispatch and
no bot that performs this step instead.

| Variable | Default | Meaning |
|---|---|---|
| `VERSION` | *(required)* | the release, `vX.Y.Z-alpha`. Must be given on the command line |
| `RELEASE_REMOTE` | `dev` | the remote to publish to: `dev`, the GitHub forge. Its fetch and push URLs must be the same |
| `AGENT_GIT` | a fixed wrapper name set in the Makefile, resolved on `PATH` | the identity and signing wrapper every git write goes through |
| `REPO_NAME` | `go-qrdb` | the literal repository name handed to the wrapper |

`VERSION`, `RELEASE_REMOTE`, `AGENT_GIT`, `REPO_NAME` and `SUBMODULE_TAGS` are
each refused when the value comes from the environment (`make -e`, including
an inherited `MAKEFLAGS=-e`).

`VERSION` is authoritative: the recipe tags `HEAD` and never writes VERSION
or commits. It refuses unless `VERSION` on `HEAD` already names the requested
release ("VERSION on HEAD names X, not Y; merge the VERSION/CHANGELOG bump
first"), `HEAD` is SSH-signed, and `HEAD` is exactly what the remote's `main`
holds. It also refuses a branch other than `main`, a dirty tree, a skewed tag
set, an existing tag, a missing CHANGELOG section and a remote whose fetch
and push URLs differ; the messages are in
[When `release-alpha` refuses](user.md#when-release-alpha-refuses). It pushes
only the tags.

Once the push lands, `.github/workflows/release.yml` fires on the tag and
validates it (api.md), with no further action from the operator.

## `make check-tag-lockstep` / `make test-tag-lockstep`

Audits the tags this clone can see: every release version has a tag for each
lockstep module, and all of them are on one commit. `test-tag-lockstep` runs
the audit's own fixtures.

## `make check-version-reconciled [RELEASE_TAG=vX.Y.Z-alpha]` / `make test-version-reconciled`

Reconciles `VERSION`, `CHANGELOG.md`'s newest released section and, when
`RELEASE_TAG` is given, the tag itself. The same check `release-alpha`,
`release.yml`'s `validate` job, and the Release Lockstep workflow all run.

## `make release-artifacts` / `make release-cross PLATFORM=<goos>/<goarch>`

Build the release binaries into `dist/`: qrdbd and the headless qrdb CLI,
each plain and FIPS, named `<binary>-<VERSION>-<goos>-<goarch>[-fips]`.
`release-artifacts` empties `dist/`, builds every platform in
`RELEASE_PLATFORMS` and writes `dist/SHA256SUMS`; it is what `release.yml`'s
`publish` job runs. `release-cross` builds one platform, and is what CI's full tier runs
for `linux/arm64`.

Both end with `make check-release-artifacts`
(`scripts/check-release-artifacts.sh`), which proves each artifact is what
its name says before anything publishes: the file exists for every binary,
platform and variant; the `GOOS`/`GOARCH` that `go version -m` reads out of
it and the ELF header's machine (62 amd64, 183 arm64) match the name; it was
built with `CGO_ENABLED=0`, `-trimpath` and every release build tag, and
records no VCS state (`-buildvcs=false`); the
`-fips` variant records `GOFIPS140=v1.26.0-cd900eea` and the plain one no `GOFIPS140`.
`release-artifacts` also requires `SHA256SUMS` to list exactly those
artifacts and every checksum to verify; `release-cross` checks its one
platform and no `SHA256SUMS`. A goarch with no known ELF machine is refused.
Every finding prints one line naming the file; the target fails after
reporting them all. `make test-check-release-artifacts` (a lint gate) pins
the check against real fixture builds.

`make release-smoke PLATFORM=<goos>/<goarch>` (`scripts/release-smoke.sh`)
runs the artifacts of one platform natively from `dist/`: for each binary
and variant the file must exist and be executable, and `<file> version` must
exit 0 and print a `<name> v<VERSION>` version line whose last field is
exactly `v<VERSION>`, and a `built:` line with the commit's time in UTC. The plain variant runs with `GODEBUG` unset,
the `-fips` one under `GODEBUG=fips140=only`, so the FIPS module's
self-test runs. `PLATFORM` must be the host's (exit 2 otherwise); neither
`release-cross` nor `release-artifacts` calls it, since they cross-build.
Every finding prints one line naming the file; the target fails after
reporting them all. `make test-release-smoke` (a lint gate) pins it with a
stub `GO` and shell-script artifacts, and builds nothing.

| Variable | Default | Meaning |
|---|---|---|
| `RELEASE_PLATFORMS` | `linux/amd64 linux/arm64` | the platforms `release-artifacts` builds |
| `PLATFORM` | *(required by `release-cross` and `release-smoke`)* | the one platform `release-cross` builds and `release-smoke` runs (the host's) |
| `PLATFORMS` | `$(RELEASE_PLATFORMS)` | the platforms `check-release-artifacts` checks |
| `CRA_SUMS` | `1` | `check-release-artifacts` also checks `SHA256SUMS` (`0` skips it) |
| `SOURCE_DATE_EPOCH` | the commit's time (`git log -1 --format=%ct`) | Unix time stamped as the build date (`built:` in `qrdbd version` and `qrdb version`) and as every server tarball entry's mtime and every SBOM's timestamp; anything but digits is refused |

## `make fetch-console` / `make stage-console` / `make build-server-webui`

Build qrdbd with the web console in it. The console is built and signed in
[qrdb-console](https://github.com/automate-the-things/qrdb-console);
`scripts/console-pins.sh` pins the one release of it that a build takes.

| Target | Network | What it does |
|---|---|---|
| `fetch-console` | yes | pulls the pinned OCI artifact with `oras`, by digest and never by a tag, checks the digest, then the archive's SHA-256, then the signature with `cosign`, and keeps the archive in `bin/console/` |
| `stage-console` | no | copies the kept archive, checks the copy's SHA-256 against the pin again, refuses an archive with a link, a special file, a path outside its top directory or no `index.html`, and unpacks it into `cmd/qrdbd/webui_dist/` |
| `build-server-webui` | no | runs `stage-console`, then compiles `bin/qrdbd` with the `webui` tag; it builds no front end and runs no `npm` |

`build-server`, `release-cross` and `release-artifacts` run `stage-console`
first too when `webui` is among their tags (`WITH_WEBUI=1`, or `webui` in
`GO_BUILD_TAGS`); without it they need no console.

The first two empty `cmd/qrdbd/webui_dist/` before they start. A refusal
prints one line that begins `stage-console:`, exits non-zero and leaves the
directory empty, so nothing unchecked is there to embed. While the pin file
says `CONSOLE_VERSION=none`, no release is pinned and all three are refused.

`scripts/stage-console.sh bump <version>` pins another release: it reads the
digest behind the tag `v<version>`, makes the checks of `fetch-console` and
rewrites the values in `scripts/console-pins.sh` together. A failure changes
none of them. `make test-stage-console` (a lint gate) pins the script with stub
`oras` and `cosign` and archives it builds itself, and `make test-build-webui`
that every build of the server with `webui` stages before it compiles.

| Pin | Meaning |
|---|---|
| `CONSOLE_VERSION` | the release, without the `v` of its tag, or `none` |
| `CONSOLE_ARTIFACT` / `CONSOLE_DIGEST` | the OCI artifact and its `sha256:` digest |
| `CONSOLE_BUNDLE_SHA256` | the SHA-256 of `qrdb-console-<version>.tar.gz` in it |
| `CONSOLE_SIGNER` / `CONSOLE_SIGNER_ISSUER` | the certificate identity (qrdb-console's release workflow at that tag) and its issuer |

## `make repro-facts` / `make repro-compare REPRO_A=<dir> REPRO_B=<dir>`

`repro-compare` (`scripts/repro-compare.sh`) fails when two builds of one
commit gave different release assets: a file in one directory and not the
other, a file whose SHA-256 differs, or a file holding the checkout path,
home directory, user name or host name of the job that built it. Every
finding prints one line naming the file; the target fails after reporting
them all. Each build records its own four values with `make repro-facts`,
which writes `dist.facts` beside `dist/`; copy the two together. A directory
that is missing or empty, or one without complete facts, is refused (exit 2).

A user name can be an ordinary word of the program, so a value counts as the
builder's unless the other build had a different one and its copy of the file
holds the same word. Run the two builds in different paths, under different
users and on different hosts: a value they share cannot be told apart, and a
file holding it fails. `make test-repro-compare` (a lint gate) pins this.

## `make test-cross PLATFORM=<goos>/<goarch>`

Compiles and links the test binaries of one platform, plain and FIPS, and
runs none of them (`go test -exec /bin/true`, `CGO_ENABLED=0`). `go test ./...`
stops at a nested `go.mod`, so each module it covers is built from its own
directory:

- the root module, `./...` twice: with the release build tags (the unit
  tests) and with the release build tags plus `integration` (every
  integration-tagged test, the `test/integration` suites included);
- the Go SDK (`sdk/go`), with the same two tag sets;
- `test/clusterproof`, with the tags `make test-clusterproof` uses
  (`codec_json,raft,clusterproof`).

The other nested modules (`test/performance/*`, `test/vanguardprobe`,
`sdk/go/gorm/conformance`) are out: no release test target runs them.
`GOFIPS140` selects the variant as
`release-cross` does. `make test-cross PLATFORM=linux/arm64` on an amd64 host
catches an arm64-only compile failure before the arm64 integration run before
the RC (engineering.md, "linux/arm64 before the RC"). Without `PLATFORM` it
prints the usage line and exits 2.

## `make test-release-alpha`

Runs the `release-alpha` recipe against a local bare remote with a throwaway
signing key. It needs no network and no credentials.
