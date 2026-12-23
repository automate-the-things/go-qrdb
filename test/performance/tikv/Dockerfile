# Build stage: compile the TiKV benchmark binary
FROM golang:1.27.5-bookworm AS builder

WORKDIR /src

# Copy go.mod files first for layer caching.
COPY go.mod go.sum ./
COPY test/performance/tikv/go.mod test/performance/tikv/go.sum test/performance/tikv/

# Rewrite the perfresult replace directive to the Docker path.
WORKDIR /src/test/performance/tikv
RUN go mod edit \
        -replace "github.com/jeremyhahn/go-quicraft/test/performance=/go-quicraft/test/performance" && \
    go mod download

# Copy source code.
WORKDIR /src
COPY test/performance/tikv/*.go test/performance/tikv/

# Build benchmark binary.
WORKDIR /src/test/performance/tikv
RUN CGO_ENABLED=0 go test -c -tags=benchmark -o /tikv-bench .

# Run stage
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
    apt-get install -y --no-install-recommends ca-certificates wget; \
    rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/01devcache

COPY --from=builder /tikv-bench /tikv-bench
COPY test/performance/tikv/docker-compose.yml /tikv/docker-compose.yml
COPY test/performance/tikv/scripts/ /tikv/scripts/

LABEL org.opencontainers.image.licenses="AGPL-3.0-only OR LicenseRef-Commercial"

WORKDIR /tikv
ENTRYPOINT ["/tikv-bench"]
CMD ["-test.bench=.", "-test.benchtime=1s", "-test.timeout=600s", "-test.benchmem", "-test.count=1", "-test.v"]
