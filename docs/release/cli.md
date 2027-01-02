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
on `main`. It is the way to cut a version with its own changelog section and
signed tags; every green push to `main` is otherwise tagged by
[release on push](architecture.md#release-on-push).

| Variable | Default | Meaning |
|---|---|---|
| `VERSION` | *(required)* | the release, `vX.Y.Z-alpha`. Must be given on the command line |
| `RELEASE_REMOTE` | `dev` | the remote to publish to: `dev`, the GitHub forge. Its fetch and push URLs must be the same |
| `AGENT_GIT` | a fixed wrapper name set in the Makefile, resolved on `PATH` | the identity and signing wrapper every git write goes through |
| `REPO_NAME` | `go-qrdb` | the literal repository name handed to the wrapper |

`VERSION`, `RELEASE_REMOTE`, `AGENT_GIT` and `REPO_NAME` are each refused when
the value comes from the environment (`make -e`, including an inherited
`MAKEFLAGS=-e`). `SUBMODULE_TAGS` is not an input: the Makefile always takes it
from `scripts/lockstep-modules.sh` and ignores any other value.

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
`RELEASE_PLATFORMS` and writes `dist/SHA256SUMS`; it is the first step of
`make release-assets`. `release-cross` builds one platform; CI's `image` job
runs it for `linux/arm64` on the full tier.

Both end with `make check-release-artifacts`
(`scripts/check-release-artifacts.sh`), which proves each artifact is what
its name says before anything publishes: the file exists for every binary,
platform and variant; the `GOOS`/`GOARCH` that `go version -m` reads out of
it and the ELF header's machine (62 amd64, 183 arm64) match the name; it was
built with `CGO_ENABLED=0`, `-trimpath` and every release build tag, and
records no VCS state (`-buildvcs=false`); the
`-fips` variant records `GOFIPS140=v1.26.0-cd900eea` and the plain one no `GOFIPS140`, or `off`.
`release-artifacts` also requires `SHA256SUMS` to list exactly those
artifacts and every checksum to verify; `release-cross` checks its one
platform and no `SHA256SUMS`. A goos other than `linux`, or a goarch with no
known ELF machine, is refused before any file is checked.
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

## `make repro-facts` / `make repro-compare REPRO_A=<dir> REPRO_B=<dir>`

`repro-compare` (`scripts/repro-compare.sh`) fails when two builds of one
commit gave different release assets: a file in one directory and not the
other, an entry that is not a regular file, a file whose SHA-256 differs, or a
file holding the checkout path, home directory, user name or host name of the
job that built it. Every finding prints one line naming the file; the target
fails after reporting them all. Each build records its own four values with `make repro-facts`,
which writes `dist.facts` beside `dist/`; copy the two together. A directory
that is missing or empty, one without complete facts, or the same directory
given twice, is refused (exit 2).

A user name can be an ordinary word of the program, so a value counts as the
builder's unless the other build had a different one and its copy of the file
holds the same word. Run the two builds in different paths, under different
users and on different hosts: a value they share cannot be told apart, and a
file holding it fails. `make test-repro-compare` (a lint gate) pins this.

## `make release-assets`

Builds everything a GitHub release carries into `dist/`; `release.yml`'s
`publish` job runs it with `BUILD_VERSION` set to the tag's version. It runs
these targets in order, each of which also runs alone:

| Target | Does |
|---|---|
| `release-artifacts` | the binaries and `SHA256SUMS`, as above |
| `release-server-tarballs` | packs each platform's plain `qrdbd` and `qrdb` with `configs/qrdb-standalone-memory.yaml` (as `qrdb.yaml`), `LICENSE`, `LICENSE-COMMERCIAL.md`, `NOTICE` and a `README` into `go-qrdb-server-<version>-<goos>-<goarch>.tar.gz` |
| `release-sdk-pack` | runs `npm ci` and `npm pack` on `sdk/typescript` at the release version with the three licence files, into `go-qrdb-sdk-<version>.tgz`, and restores `package.json` |
| `sbom` | writes the CycloneDX SBOM of each binary, tarball, npm package and Go module, and copies the image's from `IMAGE_SBOM_DIR` (default `bin`); it fails when that file is missing |
| `release-sums` | writes a `.sha256` beside every binary, tarball, npm package and SBOM |
| `release-assets-check` | fails unless `dist/` holds exactly the release's asset names, every `.sha256` verifies, each server tarball holds `qrdbd` and the three licence files under its one top directory, and each SBOM is CycloneDX and records the checksum of the file it describes |

It needs `npm` as well as Go, and the image's SBOM: `make sbom-image` writes it
into `IMAGE_SBOM_DIR` from the image `make docker-build-release` built, which
needs Docker. The work is done by `scripts/release-assets.sh`.

```
make docker-build-release BUILD_VERSION=0.59.1-alpha
make sbom-image BUILD_VERSION=0.59.1-alpha
make release-assets BUILD_VERSION=0.59.1-alpha
```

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
