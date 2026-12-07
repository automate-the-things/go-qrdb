# shellcheck shell=sh disable=SC2034 # read by make and sourced; no use here
# Tool pins: the one file every pinned tool version lives in.

# The Go toolchain: the version go.mod names, pinned by index digest.
GO_IMAGE=golang:1.27.4-alpine3.24@sha256:0a5f7fe796599ff487605987432e7619ae45beeb2fba4c2ce0b907879932aebf

# The analysers. Every literal pin in .github/workflows/ci.yml and the ARG
# defaults of the dev and gpu stages of build/docker/devcontainer/Dockerfile must match these
# (scripts/check-tool-versions.sh, `make check-tool-versions`, enforces it).
GOLANGCI_LINT_VERSION=v2.14.0
# The workflow linter `make lint` runs over .github/workflows.
ACTIONLINT_VERSION=v1.7.12
GOSEC_VERSION=v2.30.0
# gosec is built against this x/tools: the v0.49.0 its go.mod names cannot read
# the export data (version 5) Go 1.27 writes, so every import fails to type-check.
XTOOLS_VERSION=v0.52.0
# gosec is built against this x/net too: the version its go.mod names carries
# fixed vulnerabilities the toolchain image's trivy gate rejects (DS-11199).
XNET_VERSION=v0.62.0
GOVULNCHECK_VERSION=v1.8.0
# buf runs make check-proto-breaking; installed by go install, never a module dependency.
BUF_VERSION=v1.75.0

# trivy: the binary is copied out of upstream's official image. Its multi-arch
# index digest is the integrity pin (it replaced the release-archive sha256s),
# and the build checks the binary reports TRIVY_VERSION.
# Upstream's trivy_0.77.0_checksums.txt, recorded so a reader can cross-check a
# release tarball against the image; go-qrdb never downloads the tarball:
#   trivy_0.77.0_Linux-64bit.tar.gz  c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
#   trivy_0.77.0_Linux-ARM64.tar.gz  fd74c0251b136a68532f1cdbe38c3a52c2da1b4f11b0b81f643babfbc36ca595
TRIVY_VERSION=v0.77.0
TRIVY_IMAGE=ghcr.io/aquasecurity/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36
