# Copyright 2026 Jeremy Hahn
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Stage 1: build
FROM golang:1.27.5-bookworm AS builder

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
RUN CGO_ENABLED=1 go build \
    -tags "${BUILD_TAGS}" \
    -ldflags "-X github.com/jeremyhahn/go-qrdb/pkg/release.version=${BUILD_VERSION:-$(cat VERSION)} -X main.buildDate=$(date -u '+%Y-%m-%dT%H:%M:%SZ')" \
    -o /build/bin/qrdbd \
    ./cmd/qrdbd

# Stage 2: runtime
FROM debian:bookworm-slim

# Optional apt cache (#2061), as in build/docker/devcontainer/Dockerfile:
# the address arrives as the devcache_apt BuildKit secret, which no layer and
# no history entry keeps (a build argument's value is recorded in the
# history). Used when set and reachable, its apt setting removed before the
# layer ends; an absent or empty secret builds the same image from the
# public mirrors. The image has no curl, so bash's /dev/tcp probes it. The
# setting is written in apt's nested form ("Acquire { http { Proxy ...").
RUN --mount=type=secret,id=devcache_apt \
    set -eu; \
    proxy=""; \
    if [ -s /run/secrets/devcache_apt ]; then proxy=$(cat /run/secrets/devcache_apt); fi; \
    if [ -n "$proxy" ]; then \
        hp=${proxy#*://}; hp=${hp%%/*}; hp=${hp##*@}; \
        h=${hp%:*}; p=${hp##*:}; [ "$p" != "$hp" ] || p=80; \
        if timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$h" "$p" 2>/dev/null; then \
            printf 'Acquire { http { Proxy "%s"; }; };\n' "$proxy" > /etc/apt/apt.conf.d/01devcache; \
        fi; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates; \
    rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/01devcache

COPY --from=builder /build/bin/qrdbd /app/qrdbd
COPY --from=builder /build/configs/qrdb.yaml /etc/qrdb/qrdb.yaml

# Raft transport, REST admin, gRPC, QUIC
EXPOSE 63001 63002 63003 63004

# qrdbd keeps keys, credentials and PINs in mlock'd pages and needs IPC_LOCK.
LABEL io.qrdb.requires.cap-add="IPC_LOCK" \
      io.qrdb.requires.ulimit="memlock=-1:-1"
LABEL org.opencontainers.image.licenses="AGPL-3.0-only OR LicenseRef-Commercial"

ENTRYPOINT ["/app/qrdbd"]
CMD ["start", "--config", "/etc/qrdb/qrdb.yaml"]
