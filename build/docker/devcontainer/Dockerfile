# go-qrdb CI image: one Dockerfile, the shipped stages built from base.

ARG GO_IMAGE
# Build-time module and tool downloads go through the Go proxy chain in the
# goproxy BuildKit secret (DS-11899; `make` passes GO_BUILD_PROXY, else
# GOPROXY), mounted only in the RUNs that fetch and exported for that RUN
# alone, so no history entry and no image config keeps the address (a build
# argument's value is recorded in the history). An absent or empty secret
# means https://proxy.golang.org. No trailing `direct` is added
# (dependency-resolution.md, "No direct fetch, anywhere").

# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS tools
ENV GOTOOLCHAIN=local CGO_ENABLED=0 GOBIN=/out
COPY scripts/tool-pins.sh /tmp/tool-pins.sh
# gosec builds in its own module with XTOOLS_VERSION and XNET_VERSION and its version stamped by -ldflags.
# buf builds in its own module with XNET_VERSION too (buf's own go.mod still pins an x/net with a HIGH CVE).
# trivy builds from source the same way, with this image's Go and XNET_VERSION: its release binary
# carries a Go and an x/net with fixed HIGH CVEs this image's own trivy gate rejects (#2556).
RUN --mount=type=secret,id=goproxy \
    set -eu; \
    GOPROXY=https://proxy.golang.org; \
    if [ -s /run/secrets/goproxy ]; then GOPROXY=$(cat /run/secrets/goproxy); fi; \
    export GOPROXY; \
    . /tmp/tool-pins.sh; \
    go install "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_LINT_VERSION}"; \
    go install "github.com/rhysd/actionlint/cmd/actionlint@${ACTIONLINT_VERSION}"; \
    ( d="$(mktemp -d)"; cd "$d"; \
      go mod init gosec-build; \
      go get "github.com/securego/gosec/v2/cmd/gosec@${GOSEC_VERSION}" "golang.org/x/tools@${XTOOLS_VERSION}" "golang.org/x/net@${XNET_VERSION}"; \
      go install -ldflags "-X main.Version=${GOSEC_VERSION}" github.com/securego/gosec/v2/cmd/gosec; \
      cd /; rm -rf "$d" ); \
    go install "golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION}"; \
    ( d="$(mktemp -d)"; cd "$d"; \
      go mod init buf-build; \
      go get "github.com/bufbuild/buf/cmd/buf@${BUF_VERSION}" "golang.org/x/net@${XNET_VERSION}"; \
      go install github.com/bufbuild/buf/cmd/buf; \
      cd /; rm -rf "$d" ); \
    ( d="$(mktemp -d)"; cd "$d"; \
      go mod init trivy-build; \
      go get "github.com/aquasecurity/trivy/cmd/trivy@${TRIVY_VERSION}" "golang.org/x/net@${XNET_VERSION}"; \
      go install -ldflags "-s -w -X github.com/aquasecurity/trivy/pkg/version/app.ver=${TRIVY_VERSION#v}" github.com/aquasecurity/trivy/cmd/trivy; \
      cd /; rm -rf "$d" )
COPY scripts/check-trivy-version.sh /tmp/check-trivy-version.sh
RUN set -eu; \
    . /tmp/tool-pins.sh; \
    sh /tmp/check-trivy-version.sh /out/trivy "${TRIVY_VERSION}"

# First-party modules resolve through git, so this stage has git.
FROM ${GO_IMAGE} AS modules
ENV GOTOOLCHAIN=local GOFLAGS=-mod=readonly GOMODCACHE=/gomodcache
RUN apk add --no-cache git
WORKDIR /src

# Every module in the tree at its own path, because the replace directives point between them.
COPY go.mod go.sum ./
COPY sdk/go/go.mod sdk/go/go.sum sdk/go/
COPY sdk/go/gorm/conformance/go.mod sdk/go/gorm/conformance/go.sum sdk/go/gorm/conformance/
COPY test/clusterproof/go.mod test/clusterproof/go.sum test/clusterproof/
COPY test/performance/cmd/kvcompare/go.mod test/performance/cmd/kvcompare/go.sum test/performance/cmd/kvcompare/
COPY test/performance/etcd-benchmark/go.mod test/performance/etcd-benchmark/go.sum test/performance/etcd-benchmark/
COPY test/performance/qrdb/go.mod test/performance/qrdb/go.sum test/performance/qrdb/
COPY test/performance/tikv/go.mod test/performance/tikv/go.sum test/performance/tikv/
COPY test/vanguardprobe/go.mod test/vanguardprobe/go.sum test/vanguardprobe/
# The released qrdbd the upgrade tests run against, pinned in its own module (#1628).
COPY test/integration/testdata/released/go.mod test/integration/testdata/released/go.sum test/integration/testdata/released/
# The release whose lean qrdbd starts the data directory a lean build upgrades (#2781).
COPY test/integration/testdata/released-lean/go.mod test/integration/testdata/released-lean/go.sum test/integration/testdata/released-lean/

# Download the module caches in their own layer.
RUN --mount=type=secret,id=goproxy --mount=type=secret,id=gomodauth \
    set -eu; \
    GOPROXY=https://proxy.golang.org; \
    if [ -s /run/secrets/goproxy ]; then GOPROXY=$(cat /run/secrets/goproxy); fi; \
    export GOPROXY; \
    if [ -s /run/secrets/gomodauth ]; then \
      set -a; . /run/secrets/gomodauth; set +a; \
      echo "==> go mod download: Gitea module credentials mounted"; \
    else \
      echo "==> go mod download: no module credentials mounted; github.com/jeremyhahn/* resolves from the public proxy only"; \
    fi; \
    for m in . sdk/go sdk/go/gorm/conformance test/clusterproof \
        test/performance/cmd/kvcompare test/performance/etcd-benchmark \
        test/performance/qrdb test/performance/tikv test/vanguardprobe \
        test/integration/testdata/released test/integration/testdata/released-lean; do \
      echo "==> go mod download ($m)"; \
      (cd "$m" && go mod download); \
    done
# go mod verify loads the module graph, so it gets the same proxy chain.
RUN --mount=type=secret,id=goproxy \
    set -eu; \
    GOPROXY=https://proxy.golang.org; \
    if [ -s /run/secrets/goproxy ]; then GOPROXY=$(cat /run/secrets/goproxy); fi; \
    export GOPROXY; \
    for m in . sdk/go sdk/go/gorm/conformance test/clusterproof \
        test/performance/cmd/kvcompare test/performance/etcd-benchmark \
        test/performance/qrdb test/performance/tikv test/vanguardprobe \
        test/integration/testdata/released test/integration/testdata/released-lean; do \
      (cd "$m" && go mod verify); \
    done

# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS base
# GOTOOLCHAIN=local: a go.mod asking for a newer Go fails instead of downloading one.
ENV GOTOOLCHAIN=local \
    CGO_ENABLED=1 \
    GOFLAGS=-mod=readonly \
    GOMODCACHE=/gomodcache \
    GOCACHE=/gocache
RUN set -eu; \
    apk upgrade --no-cache; \
    apk add --no-cache gcc g++ musl-dev icu-dev bash; \
    addgroup -g 10001 dev; \
    adduser -D -u 10001 -G dev -h /home/dev dev; \
    install -d -m 0755 -o 10001 -g 10001 /src
COPY --from=modules /gomodcache /gomodcache
# Unpack the pinned FIPS module (the Makefile's RELEASE_FIPS_MODULE) from GOROOT into the module cache: a
# run's user cannot write there, and go unpacks it on the first GOFIPS140=<pin> command (#3118).
# Pre-warm the race-instrumented standard library, then open the build cache to any uid.
RUN set -eu; \
    GOFIPS140=v1.26.0 go list std >/dev/null; \
    chmod -R a+rX /gomodcache; \
    go build -race std; \
    chmod -R a+rwX /gocache
# Nothing fetches a module at run time (devcontainer.md §4).
ENV GOPROXY=off

# ---------------------------------------------------------------------------
# The integration image's dependency set (#2419). The integration stage builds
# the suites and the harness binaries on every tree, and most of that compile
# is the packages outside the repository, which change only with the
# dependency set. This stage lists them: for each build the integration stage
# runs, scripts/itdeps writes a package that imports
# every package outside the repository the build's own packages import. The
# source is bind-mounted, not copied, so no layer keeps it; the stage reruns
# on every tree (go list alone) and its output changes only with the
# dependency set. test/buildgates/integration_image_deps_test.go holds one
# list to each build of the integration stage, under the same tags.
FROM base AS integration-deps-list
ARG IT_TAGS
ARG IT_HARNESS_TAGS
RUN --mount=type=bind,target=/src \
    set -eu; \
    test -n "${IT_TAGS}" || { echo "IT_TAGS is required (make docker-build-it passes it)" >&2; exit 1; }; \
    test -n "${IT_HARNESS_TAGS}" || { echo "IT_HARNESS_TAGS is required (make docker-build-it passes it)" >&2; exit 1; }; \
    cd /src; \
    list=$(mktemp); \
    itdeps() { set_dir=$1; shift; go list -deps -json "$@" > "$list"; go run ./scripts/itdeps "/itdeps/$set_dir" < "$list"; }; \
    itdeps it -test -tags "${IT_TAGS}" ./test/integration; \
    itdeps harness -tags "${IT_HARNESS_TAGS}" ./cmd/qrdbd ./cmd/qrdb ./test/integration/internal/keydeliverypeer; \
    itdeps etcd -tags "${IT_HARNESS_TAGS} qrdb_etcd" ./cmd/qrdbd; \
    itdeps sealtest -tags "${IT_HARNESS_TAGS} qrdb_sealtest" ./cmd/qrdbd; \
    itdeps upgradeprobe -tags "${IT_HARNESS_TAGS} qrdb_upgrade_probe" ./cmd/qrdbd; \
    itdeps awss3 -tags "${IT_HARNESS_TAGS} awss3" ./cmd/qrdbd; \
    itdeps bridgetest -tags "${IT_HARNESS_TAGS} qrdb_bridgetest" ./cmd/qrdbd; \
    itdeps lean -tags "codec_json raft qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql" ./cmd/qrdbd; \
    rm -f "$list"; \
    cp go.mod go.sum /itdeps/; \
    mkdir -p /itdeps/sdk/go; \
    cp sdk/go/go.mod sdk/go/go.sum /itdeps/sdk/go/

# ---------------------------------------------------------------------------
# The dependency compiles of the integration image (#2419), in their own
# layers: the run-time packages, then the integration stage's builds of the
# packages integration-deps-list lists, each with the integration stage's own
# command and flags, so its builds find them in /gocache. The COPY is keyed on
# the lists' content, so a tree with the same dependency set takes these
# layers from the cache (on CI, main's registry cache: make
# docker-build-base-cache) and the integration stage compiles the
# repository's own packages alone.
FROM base AS integration-deps
# The tag sets, passed by `make docker-build-it` (see the integration stage).
ARG IT_TAGS
ARG IT_HARNESS_TAGS
# The Alpine package index checksum, passed by `make docker-build-it`.
ARG APK_INDEX_SUM
# The standalone stack (test/integration/api/docker-compose.yml) bootstraps
# its servers with curl, jq and openssl.
RUN set -eu; \
    apk upgrade --no-cache; \
    apk add --no-cache curl jq openssl
COPY --from=integration-deps-list /itdeps/ /itdeps/
# The released qrdbd the upgrade tests start (#1628), and the release whose
# lean qrdbd starts the directory a lean build upgrades (#2781). Each pin alone
# decides what is built, never this tree, so they are built here, in the cached
# stage.
COPY test/integration/testdata/released/go.mod test/integration/testdata/released/go.sum /released/
COPY test/integration/testdata/released-lean/go.mod test/integration/testdata/released-lean/go.sum /released-lean/
# The find opens the files the builds create to any uid, and leaves base's
# /gocache, already open, out of this layer.
RUN set -eu; \
    cd /itdeps; \
    out=$(mktemp -d); \
    go vet -tags "${IT_TAGS}" ./it; \
    go test -c -tags "${IT_TAGS}" -o "$out/it.test" ./it; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" ./harness; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" ./etcd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_sealtest" ./sealtest; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_upgrade_probe" ./upgradeprobe; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} awss3" ./awss3; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_bridgetest" ./bridgetest; \
    go build -buildvcs=false -tags "codec_json raft qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql" ./lean; \
    cd /released; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/qrdbd-released" github.com/jeremyhahn/go-qrdb/cmd/qrdbd; \
    cd /released-lean; \
    go build -buildvcs=false -tags "codec_json raft qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql" -o "$out/qrdbd-released-lean" github.com/jeremyhahn/go-qrdb/cmd/qrdbd; \
    cd /; \
    rm -rf "$out" /itdeps /released /released-lean; \
    find /gocache ! -perm -0666 -exec chmod a+rwX {} +

# ---------------------------------------------------------------------------
FROM base AS toolchain
ENV HOME=/tmp
RUN apk add --no-cache make git curl jq shellcheck \
      coreutils grep sed gawk findutils diffutils tar xz openssh-keygen; \
    git config --system --add safe.directory '*'
COPY --from=tools /out/ /usr/local/bin/
WORKDIR /src
USER dev:dev

# ---------------------------------------------------------------------------
# integration-deps holds the run-time packages and the dependency compiles;
# this stage builds the tree on them.
FROM integration-deps AS integration
# The tag set the suites compile under, passed by `make docker-build-it`.
ARG IT_TAGS
# The tag set sdk/go/testutil/qrdbdharness builds qrdbd and qrdb under
# (DefaultBuildTags), passed by `make docker-build-it` (IT_HARNESS_TAGS).
ARG IT_HARNESS_TAGS
WORKDIR /src
# The whole source, owned by root so the suite cannot rewrite it.
COPY --chown=root:root . ./
# Compile the suites here, so a broken build fails the image, and build
# everything each feature run builds (#2314): the suite's test binary under
# IT_TAGS (`go test -c` also fills the vet cache `go test` reads), and qrdbd and
# qrdb exactly as qrdbdharness.BuildBinary builds them (`go build -buildvcs=false
# -tags <DefaultBuildTags>` from /src), with the other harness builds the
# suites ask for: keydeliverypeer, and qrdbd under the etcd, sealtest,
# upgrade-probe, awss3 and bridgetest tags, and without qrdb_ts. The build cache they fill in /gocache seeds each run's
# gocache volume (compose.yaml), so a feature run finds every compile in the
# cache instead of rebuilding it. test/buildgates/integration_image_warm_test.go
# holds this list to the BuildBinary calls of test/integration. The packages
# outside the repository are in /gocache already (integration-deps), so these
# compile the repository's own; the files they create are opened to any uid
# as in integration-deps.
RUN set -eu; \
    test -n "${IT_TAGS}" || { echo "IT_TAGS is required (make docker-build-it passes it)" >&2; exit 1; }; \
    test -n "${IT_HARNESS_TAGS}" || { echo "IT_HARNESS_TAGS is required (make docker-build-it passes it)" >&2; exit 1; }; \
    go vet -tags "${IT_TAGS}" ./test/integration; \
    out=$(mktemp -d); \
    go test -c -tags "${IT_TAGS}" -o "$out/integration.test" ./test/integration; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/qrdbd" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/qrdb" ./cmd/qrdb; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/keydeliverypeer" ./test/integration/internal/keydeliverypeer; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" -o "$out/qrdbd-etcd" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_sealtest" -o "$out/qrdbd-sealtest" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_upgrade_probe" -o "$out/qrdbd-next" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} awss3" -o "$out/qrdbd-awss3" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_bridgetest" -o "$out/qrdbd-bridgetest" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "codec_json raft qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql" -o "$out/qrdbd-lean" ./cmd/qrdbd; \
    rm -rf "$out"; \
    find /gocache ! -perm -0666 -exec chmod a+rwX {} +
# HOME on /tmp because the root filesystem is read-only.
ENV HOME=/tmp
USER dev:dev

# Go 1.27.5: the module graph needs 1.27.4; 1.27.5 carries the standard
# library fixes govulncheck asks for (GO-2026-7037 to GO-2026-7052, #1908).
FROM golang:1.27.5-bookworm AS dev

# Optional dev-cache proxies (#2061): the apt cache and the npm registry
# arrive as the devcache_apt and devcache_npm BuildKit secrets, mounted only
# in the RUNs that read them, so no layer and no history entry keeps the
# address (a build argument's value is recorded in the history). Each is used
# when set and reachable; the apt setting, written in apt's nested form, is
# removed before its layer ends. Absent or empty secrets build the same image
# from the public mirrors.

# curl for the reachability probes below.
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install build, test, and debugging dependencies.
RUN --mount=type=secret,id=devcache_apt \
    set -eu; \
    proxy=""; \
    if [ -s /run/secrets/devcache_apt ]; then proxy=$(cat /run/secrets/devcache_apt); fi; \
    if [ -n "$proxy" ] && curl -fsS --max-time 3 -o /dev/null "$proxy"; then \
        printf 'Acquire { http { Proxy "%s"; }; };\n' "$proxy" > /etc/apt/apt.conf.d/01devcache; \
    fi; \
    apt-get update && apt-get install -y --no-install-recommends \
    make \
    git \
    bc \
    jq \
    xxd \
    openssl \
    net-tools \
    iproute2 \
    iputils-ping \
    protobuf-compiler \
    build-essential \
    pkg-config \
    libgtk-3-dev \
    libwebkit2gtk-4.1-dev \
    gnupg \
    && rm -rf /var/lib/apt/lists/*; \
    rm -f /etc/apt/apt.conf.d/01devcache

# Install Node.js 20 from NodeSource (the TypeScript SDK, make test-typescript).
RUN --mount=type=secret,id=devcache_apt --mount=type=secret,id=devcache_npm \
    set -eu; \
    proxy=""; \
    if [ -s /run/secrets/devcache_apt ]; then proxy=$(cat /run/secrets/devcache_apt); fi; \
    if [ -n "$proxy" ] && curl -fsS --max-time 3 -o /dev/null "$proxy"; then \
        printf 'Acquire { http { Proxy "%s"; }; };\n' "$proxy" > /etc/apt/apt.conf.d/01devcache; \
    fi; \
    curl -fsSL https://deb.nodesource.com/setup_20.x | bash - && \
    apt-get install -y nodejs && \
    rm -rf /var/lib/apt/lists/*; \
    rm -f /etc/apt/apt.conf.d/01devcache; \
    registry=""; \
    if [ -s /run/secrets/devcache_npm ]; then registry=$(cat /run/secrets/devcache_npm); fi; \
    if [ -n "$registry" ] && curl -fsS --max-time 3 -o /dev/null "$registry"; then \
        npm config set registry "$registry" --global; \
    fi

# Install CI and protobuf tooling.
ARG GOLANGCI_LINT_VERSION=v2.14.0
ARG GOSEC_VERSION=v2.30.0
ARG XTOOLS_VERSION=v0.53.0
ARG XNET_VERSION=v0.65.0
ARG GOVULNCHECK_VERSION=v1.8.0
ARG BUF_VERSION=v1.75.0
ARG TRIVY_VERSION=v0.77.0

# An explicitly empty version is an error.
RUN set -eu; \
    empty=''; \
    [ -n "${GOLANGCI_LINT_VERSION:-}" ] || empty="$empty GOLANGCI_LINT_VERSION"; \
    [ -n "${GOSEC_VERSION:-}" ]         || empty="$empty GOSEC_VERSION"; \
    [ -n "${XTOOLS_VERSION:-}" ]        || empty="$empty XTOOLS_VERSION"; \
    [ -n "${XNET_VERSION:-}" ]          || empty="$empty XNET_VERSION"; \
    [ -n "${GOVULNCHECK_VERSION:-}" ]   || empty="$empty GOVULNCHECK_VERSION"; \
    [ -n "${BUF_VERSION:-}" ]           || empty="$empty BUF_VERSION"; \
    [ -n "${TRIVY_VERSION:-}" ]         || empty="$empty TRIVY_VERSION"; \
    [ -z "$empty" ] || { \
        echo "ERROR: this image pins its analysers and was passed an EMPTY version for:$empty" >&2; \
        echo "  These ARGs have defaults, so an empty value did not come from" >&2; \
        echo "  omitting them -- something passed the empty string explicitly." >&2; \
        echo "  The two ways that happens:" >&2; \
        echo "    * --build-arg GOSEC_VERSION=   with nothing after the '='" >&2; \
        echo "    * a compose build arg written GOSEC_VERSION: \${GOSEC_VERSION}" >&2; \
        echo "      while that variable is unset. Use the passthrough form" >&2; \
        echo "      'GOSEC_VERSION:' with no value, which omits the arg instead" >&2; \
        echo "      and lets the default apply." >&2; \
        echo "  The pins live in the Makefile, which exports them; ci.yml is the" >&2; \
        echo "  authority and #323 checks the two agree." >&2; \
        exit 1; \
    }

# gosec builds in its own module with XTOOLS_VERSION and XNET_VERSION and its version stamped by -ldflags.
# buf builds in its own module with XNET_VERSION too (buf's own go.mod still pins an x/net with a HIGH CVE).
# trivy builds from source the same way, with this image's Go and XNET_VERSION: its release binary
# carries a Go and an x/net with fixed HIGH CVEs this image's own trivy gate rejects (#2556).
RUN for i in 1 2 3; do \
        go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_LINT_VERSION} && \
        ( d="$(mktemp -d)" && cd "$d" && \
          go mod init gosec-build && \
          go get "github.com/securego/gosec/v2/cmd/gosec@${GOSEC_VERSION}" "golang.org/x/tools@${XTOOLS_VERSION}" "golang.org/x/net@${XNET_VERSION}" && \
          go install -ldflags "-X main.Version=${GOSEC_VERSION}" github.com/securego/gosec/v2/cmd/gosec && \
          cd / && rm -rf "$d" ) && \
        go install golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION} && \
        ( d="$(mktemp -d)" && cd "$d" && \
          go mod init buf-build && \
          go get "github.com/bufbuild/buf/cmd/buf@${BUF_VERSION}" "golang.org/x/net@${XNET_VERSION}" && \
          go install github.com/bufbuild/buf/cmd/buf && \
          cd / && rm -rf "$d" ) && \
        ( d="$(mktemp -d)" && cd "$d" && \
          go mod init trivy-build && \
          go get "github.com/aquasecurity/trivy/cmd/trivy@${TRIVY_VERSION}" "golang.org/x/net@${XNET_VERSION}" && \
          go install -ldflags "-s -w -X github.com/aquasecurity/trivy/pkg/version/app.ver=${TRIVY_VERSION#v}" github.com/aquasecurity/trivy/cmd/trivy && \
          cd / && rm -rf "$d" ) && \
        go install google.golang.org/protobuf/cmd/protoc-gen-go@latest && \
        go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest && \
        exit 0; \
        echo "tool install attempt $i failed; retrying"; sleep 10; \
    done; \
    echo "tool install failed after 3 attempts"; exit 1

# Every scanner `make security` runs must be present at its pinned version.
COPY scripts/require-tool.sh /usr/local/bin/require-tool.sh
COPY scripts/check-trivy-version.sh /usr/local/bin/check-trivy-version.sh
RUN set -eu; \
    require-tool.sh golangci-lint "${GOLANGCI_LINT_VERSION}" github.com/golangci/golangci-lint/v2/cmd/golangci-lint; \
    require-tool.sh gosec "${GOSEC_VERSION}" github.com/securego/gosec/v2/cmd/gosec; \
    require-tool.sh govulncheck "${GOVULNCHECK_VERSION}" golang.org/x/vuln/cmd/govulncheck; \
    require-tool.sh buf "${BUF_VERSION}" github.com/bufbuild/buf/cmd/buf; \
    command -v trivy >/dev/null 2>&1 || { \
        echo "ERROR: trivy is not on PATH after the tool install" >&2; exit 1; }; \
    check-trivy-version.sh "$(command -v trivy)" "${TRIVY_VERSION}"

WORKDIR /workspace/go-qrdb

# Entrypoint configures QUIC UDP buffer sizes at container startup.
COPY build/docker/devcontainer/entrypoint.sh /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

# The dev image has no source; the devcontainer bind mount supplies it.
CMD ["sleep", "infinity"]

# dev-deps: the dev toolchain with the module graph pre-fetched.
FROM dev AS dev-deps

WORKDIR /workspace/go-qrdb

# Pre-fetch the module graph so the image needs no credentials at run time.
COPY go.mod go.sum* ./
COPY sdk/go/go.mod sdk/go/go.sum* sdk/go/
RUN --mount=type=secret,id=gomodauth \
    set -eu; \
    if [ -s /run/secrets/gomodauth ]; then \
      . /run/secrets/gomodauth; \
      echo "==> go mod download: Gitea module credentials MOUNTED"; \
    else \
      echo "==> go mod download: NO Gitea module credentials mounted -- github.com/jeremyhahn/* can resolve from the public proxy ONLY (correct on GitHub; on an internal host this build cannot see unmirrored tags). See dependency-resolution.md section 6."; \
    fi; \
    go mod download; \
    (cd sdk/go && go mod download)

# Stage 1: download the Go distribution.
FROM ubuntu:24.04 AS gpu-go

ARG GO_VERSION=1.27.5
ARG TARGETARCH=amd64

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Resolve the architecture token used by go.dev tarballs (amd64 / arm64).
RUN ARCH="${TARGETARCH:-amd64}" && \
    curl -fsSL "https://dl.google.com/go/go${GO_VERSION}.linux-${ARCH}.tar.gz" \
        -o /tmp/go.tar.gz && \
    tar -C /usr/local -xzf /tmp/go.tar.gz && \
    rm /tmp/go.tar.gz

# Stage 2: CUDA devel base with Go and the project toolchain.
FROM nvidia/cuda:13.2.0-devel-ubuntu24.04 AS gpu

# NVIDIA Container Toolkit runtime hints.
ENV NVIDIA_VISIBLE_DEVICES=all
ENV NVIDIA_DRIVER_CAPABILITIES=compute,utility

# Prepend the CUDA toolkit binaries (nvcc, etc.) and Go to PATH.
ENV PATH=/usr/local/cuda/bin:/usr/local/go/bin:/root/go/bin:$PATH

# Make CUDA shared libraries discoverable by the dynamic linker.
ENV LD_LIBRARY_PATH=/usr/local/cuda/lib64:${LD_LIBRARY_PATH}

# Standard Go environment variables.
ENV GOPATH=/root/go
ENV GOROOT=/usr/local/go

# Bring the Go distribution from the download stage.
COPY --from=gpu-go /usr/local/go /usr/local/go

# Install build, test, and debugging dependencies.
RUN apt-get update && apt-get install -y --no-install-recommends \
    make \
    git \
    bc \
    curl \
    net-tools \
    iproute2 \
    iputils-ping \
    protobuf-compiler \
    build-essential \
    pkg-config \
    libgtk-3-dev \
    libwebkit2gtk-4.1-dev \
    ca-certificates \
    gnupg \
    && rm -rf /var/lib/apt/lists/*

# Install CI and protobuf tooling.
ARG GOLANGCI_LINT_VERSION=v2.14.0
ARG GOSEC_VERSION=v2.30.0
ARG XTOOLS_VERSION=v0.53.0
ARG XNET_VERSION=v0.65.0
ARG GOVULNCHECK_VERSION=v1.8.0
ARG BUF_VERSION=v1.75.0

# Defaults equal the Makefile's pins; an explicitly empty value is an error.
RUN set -eu; \
    empty=''; \
    [ -n "${GOLANGCI_LINT_VERSION:-}" ] || empty="$empty GOLANGCI_LINT_VERSION"; \
    [ -n "${GOSEC_VERSION:-}" ]         || empty="$empty GOSEC_VERSION"; \
    [ -n "${XTOOLS_VERSION:-}" ]        || empty="$empty XTOOLS_VERSION"; \
    [ -n "${XNET_VERSION:-}" ]          || empty="$empty XNET_VERSION"; \
    [ -n "${GOVULNCHECK_VERSION:-}" ]   || empty="$empty GOVULNCHECK_VERSION"; \
    [ -n "${BUF_VERSION:-}" ]           || empty="$empty BUF_VERSION"; \
    [ -z "$empty" ] || { \
        echo "ERROR: this image pins its analysers and was passed an EMPTY version for:$empty" >&2; \
        echo "  These ARGs have defaults, so something passed the empty string" >&2; \
        echo "  explicitly -- a bare '--build-arg X=', or a compose arg written" >&2; \
        echo "  X: \${X} while that variable is unset. See the dev stage." >&2; \
        exit 1; \
    }

# gosec builds in its own module with XTOOLS_VERSION and XNET_VERSION and its version stamped by -ldflags.
# buf builds in its own module with XNET_VERSION too (buf's own go.mod still pins an x/net with a HIGH CVE).
RUN go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_LINT_VERSION} && \
    ( d="$(mktemp -d)" && cd "$d" && \
      go mod init gosec-build && \
      go get "github.com/securego/gosec/v2/cmd/gosec@${GOSEC_VERSION}" "golang.org/x/tools@${XTOOLS_VERSION}" "golang.org/x/net@${XNET_VERSION}" && \
      go install -ldflags "-X main.Version=${GOSEC_VERSION}" github.com/securego/gosec/v2/cmd/gosec && \
      cd / && rm -rf "$d" ) && \
    go install golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION} && \
    ( d="$(mktemp -d)" && cd "$d" && \
      go mod init buf-build && \
      go get "github.com/bufbuild/buf/cmd/buf@${BUF_VERSION}" "golang.org/x/net@${XNET_VERSION}" && \
      go install github.com/bufbuild/buf/cmd/buf && \
      cd / && rm -rf "$d" ) && \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Assert what was installed, with the same script ci.yml uses.
COPY scripts/require-tool.sh /usr/local/bin/require-tool.sh
RUN set -eu; \
    require-tool.sh golangci-lint "${GOLANGCI_LINT_VERSION}" github.com/golangci/golangci-lint/v2/cmd/golangci-lint; \
    require-tool.sh gosec "${GOSEC_VERSION}" github.com/securego/gosec/v2/cmd/gosec; \
    require-tool.sh govulncheck "${GOVULNCHECK_VERSION}" golang.org/x/vuln/cmd/govulncheck; \
    require-tool.sh buf "${BUF_VERSION}" github.com/bufbuild/buf/cmd/buf

WORKDIR /workspace/go-qrdb

# Cache module downloads in a separate layer.
COPY go.mod go.sum* ./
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

# Copy the full project source tree.
COPY . .

# Entrypoint configures QUIC UDP buffer sizes at container startup.
COPY build/docker/devcontainer/entrypoint.sh /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

# Default command runs all integration tests.
CMD ["make", "_integration-test"]
