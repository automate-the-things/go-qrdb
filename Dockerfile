# Copyright (c) 2026 Jeremy Hahn
# Copyright (c) 2026 Automate The Things, LLC
#
# This file is part of go-qrdb.
#
# go-qrdb is dual-licensed:
#
# 1. GNU Affero General Public License v3.0 (AGPL-3.0)
#    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
#
# 2. Commercial License
#    Contact licensing@automatethethings.com for commercial licensing options.

# The image is a function of the commit (docs/plans/2783.md): both bases are
# pinned by the digest of the tag beside it, every stamp is a build argument,
# and nothing in the runtime stage reads the clock or a package archive.

# Stage 1: build
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS builder

WORKDIR /build

# Cache dependency downloads.
COPY go.mod go.sum ./
COPY sdk/go/go.mod sdk/go/go.sum* sdk/go/
RUN --mount=type=secret,id=gomodauth \
    set -eu; \
    mkdir -p /tmp/stubs/go-quicraft /tmp/stubs/go-truststrap; \
    printf 'module github.com/jeremyhahn/go-quicraft\n\ngo 1.27.5\n' > /tmp/stubs/go-quicraft/go.mod; \
    printf 'module github.com/jeremyhahn/go-truststrap\n\ngo 1.27.5\n' > /tmp/stubs/go-truststrap/go.mod; \
    cp go.mod go.mod.orig; \
    sed -i 's|=> \.\./go-quicraft|=> /tmp/stubs/go-quicraft|' go.mod; \
    sed -i 's|=> \.\./go-truststrap|=> /tmp/stubs/go-truststrap|' go.mod; \
    if [ -s /run/secrets/gomodauth ]; then \
      . /run/secrets/gomodauth; \
      echo "==> go mod download: Gitea module credentials MOUNTED"; \
    else \
      echo "==> go mod download: NO Gitea module credentials mounted -- github.com/jeremyhahn/* can resolve from the public proxy ONLY (correct on GitHub; on an internal host this build cannot see unmirrored tags). See dependency-resolution.md section 6."; \
    fi; \
    GOFLAGS=-mod=mod go mod download; \
    mv go.mod.orig go.mod

# Copy source and build.
COPY . .
ARG BUILD_TAGS="codec_json raft qrdb_ts qrdb_vector"
# The release's version: release.yml passes the tag's, which an -alpha cut may
# carry above VERSION (release-versioning.md §5); unset, VERSION names it.
ARG BUILD_VERSION=""
# The commit and its time in Unix seconds, as the Makefile's GIT_COMMIT and
# SOURCE_DATE_EPOCH; unset, `qrdbd version` reports "unknown" for each.
ARG GIT_COMMIT=""
ARG SOURCE_DATE_EPOCH=""
RUN set -eu; \
    built=unknown; \
    if [ -n "${SOURCE_DATE_EPOCH}" ]; then \
      built=$(TZ=UTC0 bash -c 'printf "%(%Y-%m-%dT%H:%M:%SZ)T" "$1"' _ "${SOURCE_DATE_EPOCH}"); \
    fi; \
    CGO_ENABLED=1 go build -trimpath -buildvcs=false \
    -tags "${BUILD_TAGS}" \
    -ldflags "-X github.com/jeremyhahn/go-qrdb/pkg/release.version=${BUILD_VERSION:-$(cat VERSION)} -X main.gitCommit=${GIT_COMMIT:-unknown} -X main.buildDate=${built}" \
    -o /build/bin/qrdbd \
    ./cmd/qrdbd

# The CA bundle the runtime stage takes, as a record of the package it comes
# from and its SHA-256, in dpkg's format: scripts/sbom lists both in the image's
# SBOM and refuses an image whose bundle has no such record.
RUN set -eu; \
    dpkg-query -W -f 'Package: ${Package}\nArchitecture: ${Architecture}\nVersion: ${Version}\n' ca-certificates > /build/ca-certificates.record; \
    sum=$(sha256sum < /etc/ssl/certs/ca-certificates.crt); \
    printf 'Bundle-SHA256: %s\n' "${sum%% *}" >> /build/ca-certificates.record

# Stage 2: runtime
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c

# The CA bundle comes from the digest-pinned builder base, not from apt-get:
# the Debian archive changes between two builds of one commit, and apt and
# dpkg write the time into their logs. The modes are set here because a
# checkout's umask would otherwise reach the layer.
COPY --from=builder --chmod=0644 /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder --chmod=0644 /build/ca-certificates.record /var/lib/dpkg/status.d/ca-certificates
COPY --from=builder --chmod=0644 /usr/share/doc/ca-certificates/copyright /usr/share/doc/ca-certificates/copyright
COPY --from=builder --chmod=0755 /build/bin/qrdbd /app/qrdbd
COPY --from=builder --chmod=0644 /build/configs/qrdb.yaml /etc/qrdb/qrdb.yaml

# Raft transport, REST admin, gRPC, QUIC
EXPOSE 63001 63002 63003 63004

# qrdbd keeps keys, credentials and PINs in mlock'd pages and needs IPC_LOCK.
LABEL io.qrdb.requires.cap-add="IPC_LOCK" \
      io.qrdb.requires.ulimit="memlock=-1:-1"
LABEL org.opencontainers.image.licenses="AGPL-3.0-only OR LicenseRef-Commercial"

ENTRYPOINT ["/app/qrdbd"]
CMD ["start", "--config", "/etc/qrdb/qrdb.yaml"]
