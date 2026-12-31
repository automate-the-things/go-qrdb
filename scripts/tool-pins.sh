# shellcheck shell=sh disable=SC2034 # read by make and sourced; no use here
# Tool pins: the one file every pinned tool version lives in.

# The Go toolchain: the version go.mod names, pinned by index digest.
GO_IMAGE=golang:1.27.5-alpine3.24@sha256:b06f2e2c1335c73a9a528db388690cf5190e2d93d1352bfe962ddd2cfc21b968

# The analysers. Every literal pin in .github/workflows/ci.yml and the ARG
# defaults of the dev and gpu stages of build/docker/devcontainer/Dockerfile must match these
# (scripts/check-tool-versions.sh, `make check-tool-versions`, enforces it).
GOLANGCI_LINT_VERSION=v2.14.0
# The workflow linter `make lint` runs over .github/workflows.
ACTIONLINT_VERSION=v1.7.12
GOSEC_VERSION=v2.30.0
# gosec is built against this x/tools: the v0.49.0 its go.mod names cannot read
# the export data (version 5) Go 1.27 writes, so every import fails to type-check.
XTOOLS_VERSION=v0.53.0
# gosec, buf and trivy are built against this x/net too: the versions their
# go.mods name carry fixed vulnerabilities the toolchain image's trivy gate
# rejects (DS-11199, #2556).
XNET_VERSION=v0.65.0
GOVULNCHECK_VERSION=v1.8.0
# buf runs make check-proto-breaking; installed by go install, never a module dependency.
BUF_VERSION=v1.75.0
# oras and cosign run make fetch-console: oras pulls the console bundle by
# digest, cosign checks its signature. Installed by go install, never a module
# dependency; make stage-console and the build need neither.
ORAS_VERSION=v1.3.0
COSIGN_VERSION=v3.0.2

# trivy: the images build it from source at TRIVY_VERSION, in a throwaway
# module with GO_IMAGE's Go and XNET_VERSION, and check the binary reports
# TRIVY_VERSION. Upstream's release binary (and so its official image) is built
# with an older Go and x/net that carry fixed HIGH CVEs, which the toolchain
# image's own trivy gate rejects, and no release with them fixed exists (#2556).
# TRIVY_IMAGE, the official image by multi-arch index digest, stays pinned for
# the scans.yml and nightly.yml jobs that still run it.
# Upstream's trivy_0.77.0_checksums.txt, recorded so a reader can cross-check a
# release tarball; go-qrdb never downloads the tarball:
#   trivy_0.77.0_Linux-64bit.tar.gz  c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
#   trivy_0.77.0_Linux-ARM64.tar.gz  fd74c0251b136a68532f1cdbe38c3a52c2da1b4f11b0b81f643babfbc36ca595
TRIVY_VERSION=v0.77.0
TRIVY_IMAGE=ghcr.io/aquasecurity/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36
