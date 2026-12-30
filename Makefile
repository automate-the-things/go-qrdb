# go-qrdb build system: a distributed key-value store on multi-group Raft over QUIC.

.DEFAULT_GOAL := build

# Release inputs are unexported before the first $(shell ...), which GNU Make 4.4 runs with exported variables.
unexport VERSION RELEASE_REMOTE REPO_NAME AGENT_GIT SUBMODULE_TAGS
unexport REL_VERSION REL_REMOTE REL_REPO REL_AGENT_GIT REL_SUBMODULE_TAGS
unexport REL_ORIGIN_VERSION REL_ORIGIN_REMOTE REL_ORIGIN_REPO
unexport REL_ORIGIN_AGENT REL_ORIGIN_SUBMOD
unexport RELEASE_TAG REL_RELEASE_TAG

# Project metadata
MODULE        := github.com/jeremyhahn/go-qrdb
SERVER_BINARY := qrdbd
CLIENT_BINARY := qrdb
COVER_DIR     := coverage
# The build stamp is BUILD_VERSION so that VERSION stays the release-alpha argument.
BUILD_VERSION := $(shell cat VERSION 2>/dev/null || echo "0.0.1-alpha")
# The full hash: a short one's length depends on the clone's object count.
GIT_COMMIT    := $(shell git rev-parse HEAD 2>/dev/null || echo "unknown")
# The build's one time source is the commit's time, never the clock, so two builds of a commit are identical (#2783).
# SOURCE_DATE_EPOCH in the environment replaces it (reproducible-builds.org); BUILD_DATE is that time in UTC.
SOURCE_DATE_EPOCH ?= $(shell git log -1 --no-show-signature --format=%ct HEAD 2>/dev/null)
SOURCE_DATE_EPOCH := $(SOURCE_DATE_EPOCH)
BUILD_DATE    := $(shell e='$(SOURCE_DATE_EPOCH)'; case "$$e" in ('') echo unknown ;; (*[!0-9]*) ;; \
	(*) date -u -d "@$$e" '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null || date -u -r "$$e" '+%Y-%m-%dT%H:%M:%SZ' ;; esac)
ifeq ($(BUILD_DATE),)
$(error SOURCE_DATE_EPOCH='$(SOURCE_DATE_EPOCH)' is not a Unix time in seconds)
endif
LDFLAGS       := -X main.version=$(BUILD_VERSION) -X github.com/jeremyhahn/go-qrdb/pkg/release.version=$(BUILD_VERSION) -X main.gitCommit=$(GIT_COMMIT) -X main.buildDate=$(BUILD_DATE)

# Pinned tool versions, shared with the CI image's toolchain stage.
TOOL_PINS := scripts/tool-pins.sh
include $(TOOL_PINS)

# Go tooling
GO            := go
# Per-package go test timeout; pkg/seal under -race needs more than the 10m default, and the FIPS leg sets its own.
GOTEST_TIMEOUT ?= 30m
GOTEST        := $(GO) test -race -count=1 -v -timeout=$(GOTEST_TIMEOUT)
# COVER_GOTEST omits -count=1 so unchanged packages replay their cached result and coverage profile.
COVER_GOTEST  := $(GO) test -race -v -timeout=$(GOTEST_TIMEOUT)
# INT_GOTEST omits -race for the integration suites; INT_PARALLEL is the per-feature -parallel, one per transport.
INT_PARALLEL  ?= 5
INT_GOTEST    := $(GO) test -count=1 -v -timeout=$(GOTEST_TIMEOUT) -parallel $(INT_PARALLEL)
GOBUILD       := $(GO) build -ldflags "$(LDFLAGS)"
GOVET         := $(GO) vet
GOFMT         := gofmt
GOLINT        := golangci-lint
GOSEC         := gosec
GOVULNCHECK   := govulncheck

# gosec rule exclusions; each was measured by enabling one rule at a time, and inline #nosec covers the rest.
GOSEC_EXCLUDE := G115,G304,G704

# Directories the root-module gosec scan skips: separately pinned benchmark modules, and every
# testdata directory (fixtures, e.g. analyzer sources and scripts/depscheck's fake module cache,
# that gosec cannot typecheck). gosec matches -exclude-dir as an unanchored path regexp, so
# `testdata` drops each testdata directory at any depth (DS-11242).
GOSEC_EXCLUDE_DIRS := -exclude-dir=test/performance -exclude-dir=testdata

# Coverage
COVER_MIN     := $(or $(COVERAGE_THRESHOLD),91)

# Docker
DOCKER_IMAGE  := go-qrdb-dev
DOCKER_TAG    := latest
COMPOSE_FILE  := build/docker/devcontainer/compose.yaml

# Module credentials for every build of build/docker/devcontainer/Dockerfile, passed as the BuildKit secret GOMODAUTH from the environment.
MODULE_ENV_FILE ?=

define stage-gomodauth
set -eu; \
gomodauth_src="the job environment"; \
if [ -n '$(MODULE_ENV_FILE)' ]; then \
  [ -f '$(MODULE_ENV_FILE)' ] || { echo "ERROR: MODULE_ENV_FILE names no file" >&2; exit 1; }; \
  set -a; . '$(MODULE_ENV_FILE)'; set +a; \
  gomodauth_src="MODULE_ENV_FILE"; \
fi; \
if [ -n "$${GIT_CONFIG_KEY_0:-}" ]; then \
  GOMODAUTH="export GOPRIVATE='$${GOPRIVATE:-}'; export GIT_CONFIG_COUNT='$${GIT_CONFIG_COUNT:-}'; export GIT_CONFIG_KEY_0='$${GIT_CONFIG_KEY_0}'; export GIT_CONFIG_VALUE_0='$${GIT_CONFIG_VALUE_0:-}'"; \
  export GOMODAUTH; \
  echo "==> module credentials: from $$gomodauth_src"; \
else \
  echo "==> no module credentials set; resolving from the public proxy"; \
fi;
endef

# Benchmarks
KV_BENCHTIME  ?= 5s
QUICRAFT_ROOT ?= $(shell cd .. && pwd)/go-quicraft

# Optional feature flags (1 = enabled, 0 = disabled)
WITH_QRDB_TS     ?= 1
WITH_QRDB_VECTOR ?= 1
WITH_QRDB_VLOG   ?= 1
WITH_QRDB_SQL    ?= 1
WITH_QRDB_MYSQL  ?= 1
WITH_QRDB_PGSQL  ?= 1
WITH_QRDB_ETCD   ?= 1
WITH_QRDB_FTS    ?= 0
WITH_QRDB_GPU      ?= 0
WITH_QRDB_EMBEDDED ?= 1
WITH_QRDBD_WEBUI   ?= 0

# Object-storage cloud backends for the objstore backend and backup/restore; off by default, tag names match go-objstore.
WITH_AWS_S3        ?= 0
WITH_GCP_STORAGE   ?= 0
WITH_AZURE_BLOB    ?= 0
WITH_GLACIER       ?= 0
WITH_AZURE_ARCHIVE ?= 0
WITH_AWS   ?= 0
WITH_GCP   ?= 0
WITH_AZURE ?= 0
ifeq ($(WITH_AWS),1)
  WITH_AWS_S3 := 1
  WITH_GLACIER := 1
endif
ifeq ($(WITH_GCP),1)
  WITH_GCP_STORAGE := 1
endif
ifeq ($(WITH_AZURE),1)
  WITH_AZURE_BLOB := 1
  WITH_AZURE_ARCHIVE := 1
endif

# WITH_QRDB_SQL=0 turns off both SQL wire protocols, which run on pkg/sql.
ifeq ($(WITH_QRDB_SQL),0)
  override WITH_QRDB_MYSQL := 0
  override WITH_QRDB_PGSQL := 0
endif

# Either SQL wire protocol turns on pkg/sql unless SQL was turned off above.
ifeq ($(WITH_QRDB_MYSQL),1)
  override WITH_QRDB_SQL := 1
endif
ifeq ($(WITH_QRDB_PGSQL),1)
  override WITH_QRDB_SQL := 1
endif

# REQUIRED_TAGS are the tags no WITH_* flag can turn off.
REQUIRED_TAGS := codec_json raft

# Compute build tags from feature flags
BUILD_TAGS := $(REQUIRED_TAGS)
ifeq ($(WITH_QRDB_TS),1)
  BUILD_TAGS += qrdb_ts
endif
ifeq ($(WITH_QRDB_VECTOR),1)
  BUILD_TAGS += qrdb_vector
endif
ifeq ($(WITH_QRDB_VLOG),1)
  BUILD_TAGS += qrdb_vlog
endif
ifeq ($(WITH_QRDB_SQL),1)
  BUILD_TAGS += qrdb_sql
endif
ifeq ($(WITH_QRDB_MYSQL),1)
  BUILD_TAGS += qrdb_mysql
endif
ifeq ($(WITH_QRDB_PGSQL),1)
  BUILD_TAGS += qrdb_pgsql
endif
ifeq ($(WITH_QRDB_ETCD),1)
  BUILD_TAGS += qrdb_etcd
endif
ifeq ($(WITH_QRDB_FTS),1)
  BUILD_TAGS += qrdb_fts
endif
ifeq ($(WITH_QRDB_GPU),1)
  BUILD_TAGS += gpu
endif
ifeq ($(WITH_QRDB_EMBEDDED),1)
  BUILD_TAGS += qrdb_embedded
endif
# WITH_QRDBD_WEBUI joins the composed set only: an explicit GO_BUILD_TAGS
# replaces it, so a headless GO_BUILD_TAGS stays headless.
ifeq ($(WITH_QRDBD_WEBUI),1)
  BUILD_TAGS += qrdbd_webui
endif
# Object-storage (go-objstore) cloud backends.
ifeq ($(WITH_AWS_S3),1)
  BUILD_TAGS += awss3
endif
ifeq ($(WITH_GCP_STORAGE),1)
  BUILD_TAGS += gcpstorage
endif
ifeq ($(WITH_AZURE_BLOB),1)
  BUILD_TAGS += azureblob
endif
ifeq ($(WITH_GLACIER),1)
  BUILD_TAGS += glacier
endif
ifeq ($(WITH_AZURE_ARCHIVE),1)
  BUILD_TAGS += azurearchive
endif
# Go accepts a comma-separated -tags list as well as a space-separated one, so
# a GO_BUILD_TAGS or BUILD_TAGS given as codec_json,raft,qrdbd_webui is split
# into words before any filter-out below: a filter-out of qrdbd_webui must see
# qrdbd_webui as a word of its own. tag_comma/tag_space are defined here,
# before their first use, because a := expands at once.
tag_comma := ,
tag_empty :=
tag_space := $(tag_empty) $(tag_empty)
# BUILD_TAG_LIST is BUILD_TAGS as space-separated words, whichever separator it was given with.
BUILD_TAG_LIST = $(strip $(subst $(tag_comma),$(tag_space),$(BUILD_TAGS)))
# GO_BUILD_TAGS, when set, replaces the composed tag set, except for the optional WITH_ flags re-added below.
ifneq ($(strip $(GO_BUILD_TAGS)),)
  BUILD_TAGS := $(strip $(subst $(tag_comma),$(tag_space),$(GO_BUILD_TAGS)))
endif
# A WITH_ flag named by print-optional-test-tags is added on top of GO_BUILD_TAGS.
ifeq ($(WITH_QRDB_FTS),1)
  BUILD_TAGS := $(strip $(filter-out qrdb_fts,$(BUILD_TAG_LIST)) qrdb_fts)
endif
# WEBUI_BUILD_TAGS are qrdbd's tags in build-server-webui: the tag set above, GO_BUILD_TAGS included, plus
# qrdbd_webui and qrdb_console (the tag that embeds a staged bundle, cmd/qrdbd/webui_embed.go).
WEBUI_BUILD_TAGS := $(strip $(filter-out qrdbd_webui qrdb_console,$(BUILD_TAG_LIST)) qrdbd_webui qrdb_console)
# HEADLESS_TAGS are build-headless's tags: the tag set above, GO_BUILD_TAGS included, without any UI tag.
HEADLESS_TAGS := $(strip $(filter-out qrdbd_webui qrdb_console desktop production webkit2_41,$(BUILD_TAG_LIST)))

# Build tag flags for go commands
TAG_FLAG         := $(if $(strip $(BUILD_TAGS)),-tags "$(strip $(BUILD_TAGS))",)

# QRDB_BUILD_TAGS is exported for the integration compose build args.
export QRDB_BUILD_TAGS := $(strip $(BUILD_TAGS))

# Package paths
PKG_CONFIG         := ./pkg/config/...
PKG_DAO            := ./pkg/dao/...
PKG_SERVICE        := ./pkg/service/...
PKG_STORE          := ./pkg/store/...
PKG_REST           := ./pkg/api/rest/...
PKG_GRPC           := ./pkg/api/grpc/...
PKG_SERVER         := ./pkg/server/...
PKG_CMD            := ./cmd/qrdbd/...
PKG_PROTOCOL       := ./pkg/protocol/...
PKG_MVCC           := ./pkg/mvcc/...
PKG_WATCH          := ./pkg/watch/...
PKG_CONSISTENCY    := ./pkg/consistency/...
PKG_LEASE          := ./pkg/lease/...
PKG_INDEX          := ./pkg/index/...
PKG_ENGINE         := ./pkg/engine/...
PKG_TIMESERIES     := ./pkg/timeseries/...
PKG_WRITEMODE      := ./pkg/writemode/...
PKG_BATCH          := ./pkg/batch/...
PKG_CRYPTO_AESGCM  := ./pkg/crypto/aesgcm/...
PKG_CRYPTO_MEM     := ./pkg/crypto/mem/...
PKG_CRYPTO_SHAMIR  := ./pkg/crypto/shamir/...
PKG_STATEMACHINE   := ./pkg/statemachine/...
PKG_SEAL           := ./pkg/seal/...
PKG_SEAL_KDF       := ./pkg/seal/kdf/...
PKG_CEREMONY       := ./pkg/ceremony/...
PKG_INVITE         := ./pkg/invite/...
PKG_CREDENTIALS    := ./pkg/credentials/...
PKG_TENANT         := ./pkg/tenant/...
PKG_KVSTORE        := ./pkg/kvstore/...
PKG_STORAGE        := ./pkg/storage/...
PKG_STORAGE_FILE      := ./pkg/storage/file/...
PKG_SHARD          := ./pkg/shard/...
PKG_CAPABILITIES   := ./pkg/capabilities/...
PKG_PERMISSION     := ./pkg/permission/...
PKG_ROLE           := ./pkg/role/...
PKG_AUTH_RBAC      := ./pkg/auth/rbac/...
PKG_AUTH_MIDDLEWARE := ./pkg/auth/middleware/...
PKG_CERT           := ./pkg/cert/...
PKG_CLI            := ./cmd/qrdb/...
PKG_SQL_PROVIDER   := ./pkg/sql/provider/...
PKG_SQL_ENGINE     := ./pkg/sql/engine/...
PKG_SQL_MYSQL      := ./pkg/sql/mysql/...
PKG_SQL_PGSQL      := ./pkg/sql/pgsql/...
PKG_SQL_QUERY      := ./pkg/sql/query/...
PKG_SQL_CATALOG    := ./pkg/sql/catalog/...
PKG_SQL_PRIVILEGE  := ./pkg/sql/privilege/...
PKG_SQL_PGCATALOG  := ./pkg/sql/pgcatalog/...
PKG_ETCD           := ./pkg/api/etcd/...
PKG_DATABASE       := ./pkg/database/...
PKG_QUIC           := ./pkg/api/quic/...
PKG_MCP            := ./pkg/api/mcp/...
PKG_FTS            := ./pkg/fts/...

# SDK (separate Go module)
SDK_DIR            := sdk/go

# SDK packages addressed individually (paths are relative to SDK_DIR)
SDK_PKG_QRDBDHARNESS := ./testutil/qrdbdharness/...

# Integration test paths
INT_TEST_DIR  := ./test/integration

# Per-feature integration test selection; see the header of test/integration/features.mk.
include test/integration/features.mk

# Primary targets

.PHONY: all
all: build test lint

.PHONY: build
build: build-headless

# Headless build: qrdbd and the qrdb CLI with every feature tag of the build but no UI tag. It is `make build`:
# the web UI and the desktop client are built in https://github.com/automate-the-things/qrdb-console.
.PHONY: build-headless
build-headless: build-server-headless build-cli

.PHONY: build-server
build-server:
	$(GOBUILD) $(TAG_FLAG) -o bin/$(SERVER_BINARY) ./cmd/qrdbd

# build-server-headless builds qrdbd with HEADLESS_TAGS: never the embedded web UI, whatever the tags ask.
.PHONY: build-server-headless
build-server-headless:
	$(GOBUILD) -tags "$(HEADLESS_TAGS)" -o bin/$(SERVER_BINARY) ./cmd/qrdbd

# build-cli builds the headless qrdb CLI with HEADLESS_TAGS (build-cli-headless is the e2e tier's fixture build).
.PHONY: build-cli
build-cli:
	$(GOBUILD) -tags "$(HEADLESS_TAGS)" -o bin/$(CLIENT_BINARY) ./cmd/qrdb

# build-server-webui builds qrdbd around a web UI bundle someone staged in cmd/qrdbd/webui_dist/. The bundle is
# built in https://github.com/automate-the-things/qrdb-console; with none staged the target stops at once.
WEBUI_DIST := cmd/qrdbd/webui_dist
.PHONY: build-server-webui
build-server-webui:
	@if [ -z "$$(ls -A $(WEBUI_DIST) 2>/dev/null)" ]; then \
		echo "build-server-webui: $(WEBUI_DIST)/ is empty: build the web UI from https://github.com/automate-the-things/qrdb-console and stage it there" >&2; \
		exit 1; \
	fi
	$(GOBUILD) -tags "$(WEBUI_BUILD_TAGS)" -o bin/$(SERVER_BINARY) ./cmd/qrdbd

# Release artifacts: qrdbd and the qrdb CLI per platform, plain and FIPS, static with CGO_ENABLED=0 and gms_pure_go.
RELEASE_DIR         := dist
RELEASE_PLATFORMS   ?= linux/amd64 linux/arm64
RELEASE_FIPS_MODULE := latest
RELEASE_TAGS        := $(strip $(BUILD_TAGS) gms_pure_go)

# release-build builds qrdbd and qrdb for $(1)=GOOS $(2)=GOARCH with suffix $(3) and GOFIPS140=$(4).
# -buildvcs=false: the version stamps are the only commit facts, so a dirty or differently cloned checkout changes no byte.
release-build = for cmd in $(SERVER_BINARY) $(CLIENT_BINARY); do \
	GOOS=$(1) GOARCH=$(2) GOFIPS140=$(4) CGO_ENABLED=0 \
	$(GO) build -trimpath -buildvcs=false -ldflags "$(LDFLAGS)" -tags "$(RELEASE_TAGS)" \
	-o $(RELEASE_DIR)/$$cmd-$(BUILD_VERSION)-$(1)-$(2)$(3) ./cmd/$$cmd || exit 1; \
	done

# release-platform expands to the plain and the FIPS build of $(1)=goos/goarch.
release-platform = $(call release-build,$(word 1,$(subst /, ,$(1))),$(word 2,$(subst /, ,$(1))),,off) && \
	$(call release-build,$(word 1,$(subst /, ,$(1))),$(word 2,$(subst /, ,$(1))),-fips,$(RELEASE_FIPS_MODULE))

# release-cross builds one platform, plain and FIPS: make release-cross PLATFORM=linux/arm64
# It ends with check-release-artifacts for $(PLATFORM) without SHA256SUMS.
.PHONY: release-cross
release-cross:
	@case "$(PLATFORM)" in */*) ;; *) echo "release-cross: set PLATFORM=<goos>/<goarch>, e.g. make release-cross PLATFORM=linux/arm64" >&2; exit 2 ;; esac
	@mkdir -p $(RELEASE_DIR)
	$(call release-platform,$(PLATFORM))
	@$(MAKE) --no-print-directory check-release-artifacts PLATFORMS='$(PLATFORM)' CRA_SUMS=0

# test-cross compiles the release test binaries of one platform, plain and FIPS, without running them.
.PHONY: test-cross
test-cross:
	@case "$(PLATFORM)" in */*) ;; *) echo "test-cross: set PLATFORM=<goos>/<goarch>, e.g. make test-cross PLATFORM=linux/arm64" >&2; exit 2 ;; esac
	@set -e; os=$(word 1,$(subst /, ,$(PLATFORM))); arch=$(word 2,$(subst /, ,$(PLATFORM))); \
	for fips in off $(RELEASE_FIPS_MODULE); do \
		for tags in '$(RELEASE_TAGS)' '$(RELEASE_TAGS) integration'; do \
			echo "==> test-cross $(PLATFORM) GOFIPS140=$$fips . tags=$$tags"; \
			GOOS=$$os GOARCH=$$arch GOFIPS140=$$fips CGO_ENABLED=0 \
				$(GO) test -count=1 -vet=off -exec /bin/true -tags "$$tags" ./...; \
		done; \
		for tags in '$(RELEASE_TAGS)' '$(RELEASE_TAGS) integration'; do \
			echo "==> test-cross $(PLATFORM) GOFIPS140=$$fips $(SDK_DIR) tags=$$tags"; \
			(cd $(SDK_DIR) && GOOS=$$os GOARCH=$$arch GOFIPS140=$$fips CGO_ENABLED=0 \
				$(GO) test -count=1 -vet=off -exec /bin/true -tags "$$tags" ./...); \
		done; \
		echo "==> test-cross $(PLATFORM) GOFIPS140=$$fips test/clusterproof tags=$(MIN_TAGS),clusterproof"; \
		(cd test/clusterproof && GOOS=$$os GOARCH=$$arch GOFIPS140=$$fips CGO_ENABLED=0 \
			$(GO) test -count=1 -vet=off -exec /bin/true -tags "$(MIN_TAGS),clusterproof" ./...); \
	done
	@echo "==> test-cross $(PLATFORM): root, $(SDK_DIR) and test/clusterproof test binaries compiled, plain and FIPS"

# test-test-cross is test-cross's regression test against a recording stub go.
.PHONY: test-test-cross
test-test-cross:
	@./scripts/test-cross_test.sh

# release-artifacts builds every RELEASE_PLATFORMS entry into a clean $(RELEASE_DIR), writes SHA256SUMS and checks the set with check-release-artifacts.
.PHONY: release-artifacts
release-artifacts:
	rm -rf $(RELEASE_DIR)
	mkdir -p $(RELEASE_DIR)
	$(foreach p,$(RELEASE_PLATFORMS),$(call release-platform,$(p)) && ) true
	cd $(RELEASE_DIR) && sha256sum $(SERVER_BINARY)-* $(CLIENT_BINARY)-* > SHA256SUMS
	@$(MAKE) --no-print-directory check-release-artifacts PLATFORMS='$(RELEASE_PLATFORMS)' CRA_SUMS=1

# check-release-artifacts checks each artifact's ELF machine, GOOS/GOARCH, release flags, tags, FIPS variant and, with CRA_SUMS=1, SHA256SUMS.
PLATFORMS ?= $(RELEASE_PLATFORMS)
CRA_SUMS  ?= 1
.PHONY: check-release-artifacts
check-release-artifacts:
	@CRA_DIR='$(RELEASE_DIR)' CRA_VERSION='$(BUILD_VERSION)' CRA_PLATFORMS='$(PLATFORMS)' \
		CRA_BINARIES='$(SERVER_BINARY) $(CLIENT_BINARY)' CRA_SUMS='$(CRA_SUMS)' \
		CRA_FIPS_MODULE='$(RELEASE_FIPS_MODULE)' CRA_TAGS='$(RELEASE_TAGS)' GO='$(GO)' \
		./scripts/check-release-artifacts.sh

# The GitHub release's assets (handbook gui-projects.md §4): release-artifacts'
# binaries and SHA256SUMS, a go-qrdb-server-<version>-<goos>-<goarch>.tar.gz per
# platform, the TypeScript SDK's go-qrdb-sdk-<version>.tgz, a CycloneDX JSON SBOM
# of each of those, of each Go module and of the image, and a .sha256 beside
# each. release.yml runs `make release-assets BUILD_VERSION=<the tag's version>`.
RELEASE_ASSETS_SH := ./scripts/release-assets.sh

# Where sbom-image writes the image's SBOM, and sbom takes it from: the image is
# built in a job of its own.
IMAGE_SBOM_DIR ?= bin

.PHONY: release-assets release-server-tarballs release-sdk-pack release-sums release-assets-check sbom sbom-image
release-assets:
	@$(MAKE) --no-print-directory release-artifacts
	@$(MAKE) --no-print-directory release-server-tarballs
	@$(MAKE) --no-print-directory release-sdk-pack
	@$(MAKE) --no-print-directory sbom
	@$(MAKE) --no-print-directory release-sums
	@$(MAKE) --no-print-directory release-assets-check

# release-server-tarballs packs each platform's plain qrdbd and qrdb, the standalone memory configuration and the licence files.
# Every tarball entry's mtime is SOURCE_DATE_EPOCH, the commit's time.
release-server-tarballs:
	$(RELEASE_ASSETS_SH) server $(RELEASE_DIR) $(BUILD_VERSION) '$(SOURCE_DATE_EPOCH)' $(RELEASE_PLATFORMS)

# release-sdk-pack npm-packs sdk/typescript, built, at BUILD_VERSION; package.json is restored after.
release-sdk-pack:
	$(RELEASE_ASSETS_SH) sdk $(RELEASE_DIR) $(BUILD_VERSION) sdk/typescript

# sbom writes the CycloneDX JSON SBOM of each binary, tarball and Go module of the release into RELEASE_DIR,
# read from what was built, and adds the image's from IMAGE_SBOM_DIR (make sbom-image).
sbom:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	GO='$(GO)' $(RELEASE_ASSETS_SH) sbom $(RELEASE_DIR) $(BUILD_VERSION) '$(SOURCE_DATE_EPOCH)' $(IMAGE_SBOM_DIR) $(RELEASE_PLATFORMS)

# sbom-image writes the SBOM of the image docker-build-release built into IMAGE_SBOM_DIR.
sbom-image:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	GO='$(GO)' $(RELEASE_ASSETS_SH) image-sbom $(IMAGE_SBOM_DIR) $(BUILD_VERSION) '$(SOURCE_DATE_EPOCH)' qrdbd:$(BUILD_VERSION)

# release-sums writes a sha256sum-format .sha256 beside each binary, tarball and SBOM.
release-sums:
	$(RELEASE_ASSETS_SH) sums $(RELEASE_DIR) $(BUILD_VERSION) $(RELEASE_PLATFORMS)

# release-assets-check: RELEASE_DIR holds exactly the release's asset names and every .sha256 verifies.
release-assets-check:
	$(RELEASE_ASSETS_SH) check $(RELEASE_DIR) $(BUILD_VERSION) $(RELEASE_PLATFORMS)

# release-smoke runs every artifact of the host PLATFORM and checks its version and build date, the -fips variant under GODEBUG=fips140=only.
.PHONY: release-smoke
release-smoke:
	@RS_DIR='$(RELEASE_DIR)' RS_VERSION='$(BUILD_VERSION)' RS_BUILT='$(BUILD_DATE)' RS_PLATFORM='$(PLATFORM)' \
		RS_BINARIES='$(SERVER_BINARY) $(CLIENT_BINARY)' GO='$(GO)' \
		./scripts/release-smoke.sh

# test-release-smoke tests release-smoke with stub artifacts and a stub GO.
.PHONY: test-release-smoke
test-release-smoke:
	@GO='$(GO)' ./scripts/release-smoke_test.sh

# test-check-release-artifacts tests check-release-artifacts against built fixtures and broken copies of them.
.PHONY: test-check-release-artifacts
test-check-release-artifacts:
	@GO='$(GO)' ./scripts/check-release-artifacts_test.sh

# repro-facts records the builder of RELEASE_DIR beside it, for repro-compare: the checkout, home, user and host no asset may hold.
.PHONY: repro-facts
repro-facts:
	@./scripts/repro-compare.sh facts $(RELEASE_DIR)

# repro-compare fails when two builds of one commit differ, naming every file: make repro-compare REPRO_A=<dir> REPRO_B=<dir>
.PHONY: repro-compare
repro-compare:
	@./scripts/repro-compare.sh compare '$(REPRO_A)' '$(REPRO_B)'

# test-repro-compare tests repro-compare against fixture directories.
.PHONY: test-repro-compare
test-repro-compare:
	@./scripts/repro-compare_test.sh

# TypeScript SDK build targets
.PHONY: install-sdk
install-sdk:
	cd sdk/typescript && npm install

.PHONY: build-sdk
build-sdk: install-sdk
	cd sdk/typescript && npm run build

# test-typescript installs, typechecks, tests and builds the TypeScript SDK.
.PHONY: test-typescript
test-typescript: ## TypeScript SDK typecheck, tests and build
	cd sdk/typescript && npm ci && npx tsc --noEmit -p . && npm test && npm run build

.PHONY: clean
clean:
	$(GO) clean ./...
	rm -rf bin/ $(COVER_DIR)/ *.log *.test *.out qrdb qrdbd
	rm -rf sdk/typescript/node_modules sdk/typescript/dist

# sdk/go/proto is the public proto root and precedes "." on the include path.
# Its google/api/annotations.proto and http.proto (the google.api.http method
# option) are unmodified copies from github.com/googleapis/googleapis at commit
# 94bc991b3f1df58bc841801631715894a7ac5e28 (Apache-2.0). Their Go code is
# google.golang.org/genproto/googleapis/api/annotations, so proto does not
# generate it.
PROTO_ROOT := sdk/go/proto

.PHONY: proto
proto:
	protoc -I $(PROTO_ROOT) -I . \
		--go_out=. --go_opt=module=github.com/jeremyhahn/go-qrdb \
		--go-grpc_out=. --go-grpc_opt=module=github.com/jeremyhahn/go-qrdb \
		$(PROTO_ROOT)/qrdb/v1/permission.proto \
		pkg/api/grpc/proto/qrdbv1/consistency.proto \
		pkg/api/grpc/proto/qrdbv1/timeseries.proto \
		pkg/api/grpc/proto/qrdbv1/qrdb.proto

# A .proto defined outside go-qrdb must compile with only $(PROTO_ROOT) on the include path.
PUBLIC_PROTO_FIXTURE := test/buildgates/testdata/publicproto

.PHONY: check-public-proto
check-public-proto:
	@out=$$(mktemp -d) && trap 'rm -rf "$$out"' EXIT && \
	protoc -I $(PROTO_ROOT) -I $(PUBLIC_PROTO_FIXTURE) \
		--descriptor_set_out="$$out/billing.pb" \
		--go_out="$$out" --go-grpc_out="$$out" \
		$(PUBLIC_PROTO_FIXTURE)/billing/v1/invoice.proto && \
	echo "check-public-proto: billing/v1/invoice.proto compiles against qrdb/v1/permission.proto"

# Unit tests

# ./test/buildgates holds gates over properties of the repository rather than of the program.
# ./test/performance/runmodes smokes the run-modes benchmark harness in both modes at unit speed.
# ./internal holds the module's own internal packages (the patched internal/webtransport copy among them, #2315).
TEST_PKGS := ./pkg/... ./cmd/... ./internal/... ./test/buildgates/... ./test/performance/runmodes/...

# GO_TEST_PKGS scopes the unit, race, coverage and lint targets (test, test-sdk, coverage-leg and so
# the unit legs, coverage-merge, coverage, lint) to the packages it names, as ./-relative package
# paths; CI passes the packages a change affects. Empty, the default, every target runs its whole
# package list, as before. A package under sdk/go runs in that module. A target or leg that runs
# none of the named packages runs nothing and succeeds.
GO_TEST_PKGS ?=
# GO_SCOPE_ROOT and GO_SCOPE_SDK split GO_TEST_PKGS by module; SDK paths become relative to $(SDK_DIR).
GO_SCOPE_ROOT = $(strip $(filter-out ./$(SDK_DIR) ./$(SDK_DIR)/%,$(GO_TEST_PKGS)))
GO_SCOPE_SDK  = $(strip $(patsubst ./$(SDK_DIR)/%,./%,$(patsubst ./$(SDK_DIR),.,$(filter ./$(SDK_DIR) ./$(SDK_DIR)/%,$(GO_TEST_PKGS)))))
# go-scope-in keeps the packages of $(1) that a pattern of $(2) (./dir or ./dir/...) takes.
go-scope-in = $(strip $(foreach p,$(1),$(if $(filter $(foreach q,$(2),$(patsubst %/...,%,$(q)) $(patsubst %/...,%/%,$(q))),$(p)),$(p))))
# go-scope-none is the recipe line of target $(1) when GO_TEST_PKGS names none of its packages.
go-scope-none = @echo "$(1): GO_TEST_PKGS names none of its packages; nothing to run"
TEST_SCOPED_PKGS = $(call go-scope-in,$(GO_SCOPE_ROOT),$(TEST_PKGS))

# With GO_TEST_PKGS set, test also runs the sdk/go packages it names, in the SDK module: a scoped CI
# unit leg runs `make test` alone, and would otherwise drop them (#2315). Unset, test-sdk runs them.
.PHONY: test
# TEST_GO_ENV starts test's go test without the run's selection. A scoped run (make test
# GO_BUILD_TAGS=... GO_TEST_PKGS=..., as CI runs the affected packages) must not hand it to the make
# runs of the packages it tests: ./test/buildgates reads the Makefile's defaults through make, and a
# make started under go test would take GO_BUILD_TAGS and GO_TEST_PKGS from its environment (set
# there or exported by this make) and every command-line override from MAKEFLAGS. Only this recipe's
# go test command loses them: its own -tags and packages are expanded by this make first, and every
# other recipe, test-clusterproof included, keeps its environment and overrides.
TEST_GO_ENV = env -u GO_BUILD_TAGS -u GO_TEST_PKGS -u MAKEFLAGS -u MFLAGS -u MAKELEVEL
test: test-clusterproof
	$(if $(strip $(GO_TEST_PKGS)),$(if $(TEST_SCOPED_PKGS)$(GO_SCOPE_SDK),$(if $(TEST_SCOPED_PKGS),$(TEST_GO_ENV) $(GOTEST) $(TAG_FLAG) $(TEST_SCOPED_PKGS)),$(call go-scope-none,test)),$(TEST_GO_ENV) $(GOTEST) $(TAG_FLAG) $(TEST_PKGS))
	$(if $(strip $(GO_TEST_PKGS)),$(if $(GO_SCOPE_SDK),cd $(SDK_DIR) && $(TEST_GO_ENV) $(GOTEST) $(TAG_FLAG) $(GO_SCOPE_SDK)))
	$(UPGRADE_PROBE_RUN)

# Unit legs: CI splits the unit suites into parallel legs by measured wall time; `rest` and `sdk` take every package no leg names.
unit-skip = $(subst $(space),|,$(strip $(foreach l,$(1),$(UNIT_RUN_$(l)))))
UNIT_LEG_tenant-lifecycle := ./pkg/tenant
UNIT_RUN_tenant-lifecycle := ^Test(TenantService|CreateTenant|StoreResolver|DeleteTenant|UndoCreate)
UNIT_LEG_tenant        := ./pkg/tenant
UNIT_SKIP_tenant        = $(call unit-skip,tenant-lifecycle)
UNIT_LEG_seal-barrier  := ./pkg/seal
UNIT_RUN_seal-barrier  := ^Test(Barrier|StorageBarrier|ChangePassword|SealStore|TenantBarrier)
UNIT_LEG_seal          := ./pkg/seal
UNIT_SKIP_seal          = $(call unit-skip,seal-barrier)
UNIT_LEG_server-raft   := ./pkg/server
UNIT_RUN_server-raft   := ^Test(Raft|ReattachRaft)
UNIT_LEG_server        := ./pkg/server
UNIT_SKIP_server        = $(call unit-skip,server-raft)
UNIT_LEG_auth          := ./pkg/server/lifecycle/... ./pkg/auth/... ./cmd/...
UNIT_LEG_service       := ./pkg/service/... ./pkg/database/... ./pkg/statemachine/... ./pkg/engine/... \
                          ./pkg/dao/... ./pkg/store/...
UNIT_LEG_api-keys      := ./pkg/api/... ./pkg/seal/encfs/... ./pkg/seal/kdf/... ./pkg/seal/sealtest/... \
                          ./pkg/ceremony/... ./pkg/credentials/... ./pkg/firstboot/... ./pkg/pin/... \
                          ./pkg/clusterseal/... ./pkg/barrierinit/... ./pkg/authfactors/... \
                          ./pkg/keywrap/... ./pkg/dek/... ./pkg/sql/...
# vector and storage take the slowest packages `rest` ran (#2179); `rest` keeps the remainder. powerloss
# (#2420) is pkg/util/fsync/powerloss, 202.9 s of the 13.8-minute storage coverage job (merge_group run
# 49353923830), and the coverage run of the subprocess packages, COVER_SUBPROCESS_LEG: storage keeps the
# remainder of its packages and their compile, so neither leg holds both long runs.
UNIT_LEG_vector        := ./pkg/vector/... ./pkg/storage/vector/...
UNIT_LEG_storage       := ./pkg/util/fsync ./pkg/index/... ./pkg/vlog/... ./pkg/audit/... ./pkg/tenant/tenanttest/... \
                          ./pkg/secure/analyzer/... ./pkg/storage/objstore/... ./pkg/sqlitevfs/... ./pkg/rowlock/...
UNIT_LEG_powerloss     := ./pkg/util/fsync/powerloss/...
UNIT_LEG_sdk-transport := ./transport/...
# sdk/go/node, the slowest package `sdk` ran (523 s of its 673 s step in CI), is split by test name: sdk-cluster
# takes the clustered-node tests (335 s), sdk-node the rest of the package (187 s); `sdk` keeps the remainder.
UNIT_LEG_sdk-cluster   := ./node
UNIT_RUN_sdk-cluster   := ^Test(Clustered|NewClustered|RunningCluster)
UNIT_LEG_sdk-node      := ./node
UNIT_SKIP_sdk-node      = $(call unit-skip,sdk-cluster)
UNIT_ROOT_LEGS := tenant-lifecycle tenant seal-barrier seal server-raft server auth service api-keys vector storage powerloss
UNIT_SDK_LEGS  := sdk-transport sdk-cluster sdk-node
UNIT_LEGS      := $(UNIT_ROOT_LEGS) rest $(UNIT_SDK_LEGS) sdk

# FIPS 140-3 shards (Tenant 12:55Z review of #1902): the FIPS legs test every package the unit legs
# test, `make test` and `make test-sdk` (print-fips-packages), each test once, split into the FIPS_LEGS
# shards by measured time. A package one shard cannot hold runs split by test name with its unit legs'
# filters: FIPS_SHARD_<shard> names the split legs a shard runs, and that shard runs nothing else
# (fips_split_test.go proves a split package's legs select each of its tests once, fips_legs_test.go
# that every one of them is in a shard). Every other package runs whole on one of the shards that name
# no split leg: heaviest first, each to the least loaded of them (longest processing time first), its
# weight its FIPS_WEIGHTS seconds plus FIPS_PKG_COST for building and linking its test binary. The last
# shard also runs test-clusterproof, as the `rest` leg did, and starts loaded with its
# FIPS_CLUSTERPROOF_COST. The weights are the seconds go test reported under FIPS in merge_group run
# 48823298640; a package not listed weighs FIPS_PKG_COST alone.
# Five shards (#2314; eight before): each shard's fixed cost (runner, toolchain image) is paid five
# times, not eight. sdk/go/node's two split legs share shard-1 and pkg/server's two share shard-2; the
# other three shards take every other package. The package list and each test's single run are
# unchanged.
FIPS_LEGS              := shard-1 shard-2 shard-3 shard-4 shard-5
FIPS_SHARD_shard-1     := sdk-cluster sdk-node
FIPS_SHARD_shard-2     := server-raft server
# FIPS_BUILD_LEG is the one shard whose ci.yml fips job builds every package against the FIPS module
# (`go build ./...`) before its tests (#2314): the build is the same in every shard, so one proves it.
# test/buildgates/fips_legs_test.go fails unless exactly that shard runs the build step.
FIPS_BUILD_LEG         := shard-1
FIPS_SPLIT             := $(foreach l,$(FIPS_LEGS),$(FIPS_SHARD_$(l)))
FIPS_WEIGHTS           := sdk/go/conformance=178 pkg/server/lifecycle=168 pkg/tenant=149 pkg/service=104 \
                          cmd/qrdb=101 sdk/go=100 pkg/seal=98 sdk/go/internal/apisurface=94 \
                          pkg/util/fsync/powerloss=69 test/buildgates=60 cmd/qrdbd=59 \
                          test/performance/runmodes=47 sdk/go/transport/embedded/internal/scopegen=45 \
                          pkg/credentials=40 pkg/ceremony=35 pkg/auth=35 pkg/database=34 pkg/statemachine=29 \
                          pkg/firstboot=26 sdk/go/transport/grpc=20
FIPS_PKG_COST          := 3
FIPS_CLUSTERPROOF_COST := 130
fips-leg-check = case " $(FIPS_LEGS) " in *" $(1) "*) ;; \
	*) echo "FIPS_LEG must be one of: $(FIPS_LEGS)" >&2; exit 2 ;; esac

# Helpers for the unit legs: module directory, leg check, test filter and taken packages.
unit-leg-dir = $(if $(filter $(1),$(UNIT_SDK_LEGS) sdk),$(SDK_DIR),.)
unit-leg-check = case " $(UNIT_LEGS) " in *" $(1) "*) ;; \
	*) echo "$(2) must be one of: $(UNIT_LEGS)" >&2; exit 2 ;; esac
unit-leg-filter = $(if $(UNIT_RUN_$(1)),-run '$(UNIT_RUN_$(1))') \
	$(if $(UNIT_SKIP_$(1)),-skip '$(UNIT_SKIP_$(1))')
unit-leg-taken = $(GO) list $(TAG_FLAG) $(foreach l,$(if $(filter $(1),sdk),$(UNIT_SDK_LEGS),$(UNIT_ROOT_LEGS)),$(UNIT_LEG_$(l)))

# print-fips-packages prints everything the FIPS shards run, one line each: `<module dir> <import path>`
# for a package run whole, `<module dir> <import path> <unit leg>` for a FIPS_SPLIT leg's share of its
# package. Together they are the packages of `make test` (dir .) and of `make test-sdk` ($(SDK_DIR)).
.PHONY: print-fips-packages
print-fips-packages:
	@set -e; \
	split=; \
	$(foreach l,$(FIPS_SPLIT),p=$$(cd $(call unit-leg-dir,$(l)) && $(GO) list $(TAG_FLAG) $(UNIT_LEG_$(l))); \
		[ "$$(printf '%s\n' $$p | wc -w)" -eq 1 ] || { echo "print-fips-packages: split leg $(l) must name one package: $$p" >&2; exit 1; }; \
		printf '%s %s %s\n' '$(call unit-leg-dir,$(l))' "$$p" '$(l)'; split="$$split$$p "; ) \
	all=$$($(GO) list $(TAG_FLAG) $(TEST_PKGS)) || { echo "print-fips-packages: go list $(TEST_PKGS) failed" >&2; exit 1; }; \
	sdk=$$(cd $(SDK_DIR) && $(GO) list $(TAG_FLAG) ./...) || { echo "print-fips-packages: go list ./... in $(SDK_DIR) failed" >&2; exit 1; }; \
	all=$$(printf '%s\n' $$all | LC_ALL=C sort -u); \
	sdk=$$(printf '%s\n' $$sdk | LC_ALL=C sort -u); \
	for p in $$all; do case " $$split" in *" $$p "*) ;; *) printf '. %s\n' "$$p" ;; esac; done; \
	for p in $$sdk; do case " $$split" in *" $$p "*) ;; *) printf '%s %s\n' '$(SDK_DIR)' "$$p" ;; esac; done

# print-fips-leg-packages prints FIPS_LEG's share of print-fips-packages, in the same format: the split
# legs FIPS_SHARD_$(FIPS_LEG) names, or the whole packages the longest-processing-time-first deal over
# the shards that name none gives it.
.PHONY: print-fips-leg-packages
print-fips-leg-packages:
	@$(call fips-leg-check,$(FIPS_LEG))
	@set -e; \
	list=$$($(MAKE) -s --no-print-directory print-fips-packages); \
	printf '%s\n' "$$list" | awk -v mod='$(MODULE)/' -v weights='$(strip $(FIPS_WEIGHTS))' -v cost='$(FIPS_PKG_COST)' \
		'BEGIN { n = split(weights, w, " "); for (i = 1; i <= n; i++) { split(w[i], kv, "="); wt[kv[1]] = kv[2] } } \
		NF == 2 { k = substr($$2, 1, length(mod)) == mod ? substr($$2, length(mod) + 1) : $$2; \
			printf "%d\t%d\t%s\n", (k in wt ? wt[k] : 0) + cost, NR, $$0; next } \
		{ printf "split\t%d\t%s\n", NR, $$0 }' | \
	LC_ALL=C sort -t "$$(printf '\t')" -k1,1nr -k2,2n | \
	awk -F '\t' -v want='$(FIPS_LEG)' -v last='$(lastword $(FIPS_LEGS))' -v cp='$(FIPS_CLUSTERPROOF_COST)' \
		-v pinned='$(foreach l,$(FIPS_LEGS),$(l)=$(subst $(space),$(comma),$(strip $(FIPS_SHARD_$(l)))))' \
		'BEGIN { n = split(pinned, ps, " "); \
			for (i = 1; i <= n; i++) { split(ps[i], kv, "="); \
				if (kv[2] != "") { m = split(kv[2], ls, ","); for (j = 1; j <= m; j++) owner[ls[j]] = kv[1] } \
				else { free[++f] = kv[1]; load[kv[1]] = 0 } } \
			if (last in load) load[last] = cp } \
		$$1 == "split" { split($$3, fs, " "); if (owner[fs[3]] == want) print $$3; next } \
		{ best = free[1]; for (i = 2; i <= f; i++) if (load[free[i]] < load[best]) best = free[i]; \
			load[best] += $$1; if (best == want) print $$3 }'

# print-unit-leg-filter prints the -run and -skip patterns UNIT_LEG passes to go test.
.PHONY: print-unit-leg-filter
print-unit-leg-filter:
	@$(call unit-leg-check,$(UNIT_LEG),UNIT_LEG)
	@printf 'run=%s\nskip=%s\n' '$(UNIT_RUN_$(UNIT_LEG))' '$(UNIT_SKIP_$(UNIT_LEG))'

.PHONY: print-fips-legs
print-fips-legs:
	@printf '%s\n' $(FIPS_LEGS)

# print-fips-build-leg prints FIPS_BUILD_LEG, the shard that builds every package against the FIPS module.
.PHONY: print-fips-build-leg
print-fips-build-leg:
	@printf '%s\n' $(FIPS_BUILD_LEG)

# print-fips-weights prints FIPS_WEIGHTS, one `<package path>=<seconds>` per line.
.PHONY: print-fips-weights
print-fips-weights:
	@printf '%s\n' $(FIPS_WEIGHTS)

# print-test-pkgs prints the package patterns `make test` runs.
.PHONY: print-test-pkgs
print-test-pkgs:
	@printf '%s\n' $(TEST_PKGS)

# print-unit-leg-packages prints the import paths UNIT_LEG runs.
.PHONY: print-unit-leg-packages
print-unit-leg-packages:
	@$(call unit-leg-check,$(UNIT_LEG),UNIT_LEG)
	@cd $(call unit-leg-dir,$(UNIT_LEG)) && case "$(UNIT_LEG)" in \
	rest) all=$$($(GO) list $(TAG_FLAG) $(TEST_PKGS)) && \
		taken=$$($(call unit-leg-taken,rest)) && \
		printf '%s\n' "$$all" | grep -vxF "$$taken" ;; \
	sdk) all=$$($(GO) list $(TAG_FLAG) ./...) && \
		taken=$$($(call unit-leg-taken,sdk)) && \
		printf '%s\n' "$$all" | grep -vxF "$$taken" ;; \
	*) $(GO) list $(TAG_FLAG) $(UNIT_LEG_$(UNIT_LEG)) ;; \
	esac

.PHONY: test-fips-leg
test-fips-leg:
	@$(call fips-leg-check,$(FIPS_LEG))
	$(if $(filter $(lastword $(FIPS_LEGS)),$(FIPS_LEG)),$(MAKE) --no-print-directory test-clusterproof)
	@set -e; \
	list=$$($(MAKE) -s --no-print-directory print-fips-leg-packages FIPS_LEG=$(FIPS_LEG)); \
	root=$$(printf '%s\n' "$$list" | while read -r d p l; do if [ "$$d" = . ] && [ -z "$$l" ]; then echo "$$p"; fi; done); \
	sdk=$$(printf '%s\n' "$$list" | while read -r d p l; do if [ "$$d" = '$(SDK_DIR)' ] && [ -z "$$l" ]; then echo "$$p"; fi; done); \
	if [ -z "$${root}$${sdk}$(strip $(FIPS_SHARD_$(FIPS_LEG)))" ]; then echo "test-fips-leg: $(FIPS_LEG) runs no package" >&2; exit 1; fi; \
	rc=0; \
	$(foreach l,$(FIPS_SHARD_$(FIPS_LEG)),echo "cd $(call unit-leg-dir,$(l)) && $(GOTEST) $(TAG_FLAG) $(call unit-leg-filter,$(l)) $(UNIT_LEG_$(l))"; \
		(cd $(call unit-leg-dir,$(l)) && $(GOTEST) $(TAG_FLAG) $(call unit-leg-filter,$(l)) $(UNIT_LEG_$(l))) || rc=$$?; ) \
	if [ -n "$$root" ]; then echo "$(GOTEST) $(TAG_FLAG) $$root"; $(GOTEST) $(TAG_FLAG) $$root || rc=$$?; fi; \
	if [ -n "$$sdk" ]; then echo "cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $$sdk"; (cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $$sdk) || rc=$$?; fi; \
	exit $$rc

# The FIPS tier on the packages a range touches (#2489), so a lane can run before it pushes what the
# merge queue's FIPS 140-3 shards would run on its change. FIPS_TOUCHED_ENV is the FIPS job's environment,
# ci.yml's FIPS_ENV (fips_touched_test.go holds the two equal). FIPS_TOUCHED_GIT is the git that reads the
# range, a seam for that test. BASE has a default of its own (check-changelog-fragments), and a calling
# make exports its own, so both BASE and TIP must come from the command line. A revision is text another
# contributor may have chosen, so neither reaches the shell's source: both targets export them unexpanded
# (as check-changelog-fragments does) as FIPS_TOUCHED_BASE and FIPS_TOUCHED_TIP, and fips-touched-resolve
# turns them, as quoted shell variables, into the commit IDs base and tip that every later step uses. The
# packages and their tests are the work tree's, so TIP must be HEAD (as in scripts/touched-packages.sh).
FIPS_TOUCHED_ENV := GOFIPS140=latest GODEBUG=fips140=only
FIPS_TOUCHED_GIT ?= git
fips-touched-check = if [ '$(origin BASE)' != 'command line' ] || [ '$(origin TIP)' != 'command line' ] || \
	[ -z "$$FIPS_TOUCHED_BASE" ] || [ -z "$$FIPS_TOUCHED_TIP" ]; then \
	echo "usage: make $@ BASE=<sha> TIP=<sha>" >&2; exit 2; fi
fips-touched-resolve = \
	base=$$($(FIPS_TOUCHED_GIT) rev-parse --verify --quiet --end-of-options "$$FIPS_TOUCHED_BASE^{commit}") || \
		{ echo "$@: BASE names no commit" >&2; exit 2; }; \
	tip=$$($(FIPS_TOUCHED_GIT) rev-parse --verify --quiet --end-of-options "$$FIPS_TOUCHED_TIP^{commit}") || \
		{ echo "$@: TIP names no commit" >&2; exit 2; }; \
	head=$$($(FIPS_TOUCHED_GIT) rev-parse --verify --quiet HEAD) || { echo "$@: HEAD names no commit" >&2; exit 2; }; \
	if [ "$$head" != "$$tip" ]; then \
		echo "$@: HEAD is not TIP; packages are read from the work tree, so check out TIP first" >&2; exit 2; fi
print-fips-touched-packages test-fips-touched: override export FIPS_TOUCHED_BASE := $(value BASE)
print-fips-touched-packages test-fips-touched: override export FIPS_TOUCHED_TIP := $(value TIP)

# print-fips-touched-packages prints the lines of print-fips-packages, in its format, whose package
# BASE..TIP touches: a file in the package's directory, or under a testdata directory of it, was added,
# modified or deleted (--no-renames: a moved file counts in the directory it left and in the one it entered).
# git names the paths NUL-terminated (-z), as they are, never quoted or escaped, whatever bytes they hold
# (#2679). tr turns each NUL into the newline the awk reads lines by and each newline inside a path into a
# `?`: neither is a slash, and no Go import path holds either, so every directory that can name a package,
# and every testdata component, reads as it is. The listing goes to a file first, so a failing git diff
# fails the target (sh has no pipefail).
# A split package prints every one of its split-leg lines. It prints nothing when the range touches no
# package the FIPS shards run.
.PHONY: print-fips-touched-packages
print-fips-touched-packages:
	@$(fips-touched-check)
	@set -e; \
	$(fips-touched-resolve); \
	names=$$(mktemp); trap 'rm -f "$$names"' EXIT; \
	$(FIPS_TOUCHED_GIT) diff -z --name-only --no-renames "$$base" "$$tip" -- >"$$names"; \
	changed=$$(tr '\n\000' '?\n' <"$$names"); \
	if [ -z "$$changed" ]; then exit 0; fi; \
	list=$$($(MAKE) -s --no-print-directory print-fips-packages); \
	{ printf '%s\n' "$$changed"; echo '::fips-packages::'; printf '%s\n' "$$list"; } | \
	awk -v mod='$(MODULE)' \
		'!sep { if ($$0 == "::fips-packages::") { sep = 1; next } \
			n = split($$0, part, "/"); pre = ""; \
			for (i = 1; i < n; i++) { if (part[i] == "testdata") touched[pre == "" ? "." : pre] = 1; \
				pre = pre == "" ? part[i] : pre "/" part[i] } \
			touched[pre == "" ? "." : pre] = 1; next } \
		NF >= 2 { rel = $$2 == mod ? "." : (index($$2, mod "/") == 1 ? substr($$2, length(mod) + 2) : $$2); \
			if (rel in touched) print }'

# test-fips-touched runs the FIPS tier, under FIPS_TOUCHED_ENV, on print-fips-touched-packages the way
# test-fips-leg runs a shard: each split leg with its unit-leg filter, then the whole packages of each
# module in one go test, and test-clusterproof when the range touches test/clusterproof (the last shard
# runs it). It fails when any of them fails.
.PHONY: test-fips-touched
test-fips-touched:
	@$(fips-touched-check)
	@set -e; \
	$(fips-touched-resolve); \
	list=$$($(MAKE) -s --no-print-directory print-fips-touched-packages BASE="$$base" TIP="$$tip"); \
	cp=$$($(FIPS_TOUCHED_GIT) diff --name-only --no-renames "$$base" "$$tip" -- test/clusterproof); \
	if [ -z "$$list$$cp" ]; then echo "test-fips-touched: $$base..$$tip touches no package the FIPS shards run"; exit 0; fi; \
	export $(FIPS_TOUCHED_ENV); \
	echo "test-fips-touched: $(FIPS_TOUCHED_ENV) on what $$base..$$tip touches"; \
	root=$$(printf '%s\n' "$$list" | while read -r d p l; do if [ "$$d" = . ] && [ -z "$$l" ]; then echo "$$p"; fi; done); \
	sdk=$$(printf '%s\n' "$$list" | while read -r d p l; do if [ "$$d" = '$(SDK_DIR)' ] && [ -z "$$l" ]; then echo "$$p"; fi; done); \
	legs=" $$(printf '%s\n' "$$list" | while read -r d p l; do if [ -n "$$l" ]; then printf '%s ' "$$l"; fi; done)"; \
	rc=0; \
	if [ -n "$$cp" ]; then $(MAKE) --no-print-directory test-clusterproof || rc=$$?; fi; \
	$(foreach l,$(FIPS_SPLIT),case "$$legs" in (*" $(l) "*) \
		echo "cd $(call unit-leg-dir,$(l)) && $(GOTEST) $(TAG_FLAG) $(call unit-leg-filter,$(l)) $(UNIT_LEG_$(l))"; \
		(cd $(call unit-leg-dir,$(l)) && $(GOTEST) $(TAG_FLAG) $(call unit-leg-filter,$(l)) $(UNIT_LEG_$(l))) || rc=$$? ;; esac; ) \
	if [ -n "$$root" ]; then echo "$(GOTEST) $(TAG_FLAG) $$root"; $(GOTEST) $(TAG_FLAG) $$root || rc=$$?; fi; \
	if [ -n "$$sdk" ]; then echo "cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $$sdk"; (cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $$sdk) || rc=$$?; fi; \
	exit $$rc

# Unit tests of the cluster proof harness, a separate module under the clusterproof tag.
.PHONY: test-clusterproof
test-clusterproof:
	cd test/clusterproof && $(GOTEST) -tags "$(MIN_TAGS),clusterproof" ./...

# Unit tests of the etcd conformance harness, a separate module under the etcdconformance tag.
.PHONY: test-etcdconformance
test-etcdconformance:
	cd test/etcdconformance && $(GOTEST) -tags "$(MIN_TAGS),etcdconformance" ./...
	cd test/etcdconformance/storage && $(GOTEST) -tags "$(MIN_TAGS),etcdconformance" ./...

# The conformance harness command, run in its module; arguments are paths from there.
ETCD_CONFORMANCE_RUN = cd test/etcdconformance && $(GO) run -tags "$(MIN_TAGS),etcdconformance" ./cmd/etcdconformance

# Fail unless versions.json pins the newest stable Kubernetes minors and tags the module proxy serves (network).
.PHONY: etcd-conformance-versions-check
etcd-conformance-versions-check:
	$(ETCD_CONFORMANCE_RUN) versions-check

# Assemble the legs' reports in ETCD_CONFORMANCE_LEGS into result.json and print the summary; fail unless every leg passed.
# ETCD_CONFORMANCE_DIGEST is the image under test, empty for a run of the versions suite alone.
ETCD_CONFORMANCE_LEGS ?= build/etcd-conformance/legs
ETCD_CONFORMANCE_OUT ?= build/etcd-conformance/result.json
ETCD_CONFORMANCE_SUITES ?= versions
ETCD_CONFORMANCE_COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null)
ETCD_CONFORMANCE_DIGEST ?=
.PHONY: etcd-conformance-result
etcd-conformance-result:
	@$(ETCD_CONFORMANCE_RUN) result -suites "$(ETCD_CONFORMANCE_SUITES)" -legs "$(abspath $(ETCD_CONFORMANCE_LEGS))" \
		-commit "$(ETCD_CONFORMANCE_COMMIT)" -image-digest "$(ETCD_CONFORMANCE_DIGEST)" -out "$(abspath $(ETCD_CONFORMANCE_OUT))"

# The conformance cluster: the release image with the etcd listener built in, three nodes on the
# mvcc state machine and one etcd-enabled database (scripts/etcd-conformance.sh). Every leg past
# `versions` starts from etcd-conformance-up and reads $(ETCD_CONFORMANCE_DIR)/etcd.env.
ETCD_CONFORMANCE_IMAGE ?= qrdbd-etcd:$(BUILD_VERSION)
ETCD_CONFORMANCE_DIR ?= build/etcd-conformance/cluster
.PHONY: etcd-conformance-image
etcd-conformance-image:
	$(MAKE) docker-build-release RELEASE_IMAGE="$(ETCD_CONFORMANCE_IMAGE)" \
		RELEASE_IMAGE_TAGS="codec_json raft qrdb_ts qrdb_vector qrdb_etcd"

.PHONY: etcd-conformance-up
etcd-conformance-up:
	GO="$(GO)" ETCD_CONFORMANCE_TAGS="$(MIN_TAGS),etcdconformance" \
		scripts/etcd-conformance.sh up "$(ETCD_CONFORMANCE_DIR)" "$(ETCD_CONFORMANCE_IMAGE)"

# Every node's log in $(ETCD_CONFORMANCE_DIR)/logs, with no key, PIN or token in it.
.PHONY: etcd-conformance-logs
etcd-conformance-logs:
	scripts/etcd-conformance.sh logs "$(ETCD_CONFORMANCE_DIR)"

# Remove the cluster and throw away the run's admin certificate, keys and PINs.
.PHONY: etcd-conformance-down
etcd-conformance-down:
	scripts/etcd-conformance.sh down "$(ETCD_CONFORMANCE_DIR)"

# The `cluster` suite: every node serves the database's etcd listener.
.PHONY: etcd-conformance-cluster
etcd-conformance-cluster:
	set -a && . "$(abspath $(ETCD_CONFORMANCE_DIR))/etcd.env" && set +a && \
		cd test/etcdconformance && $(GOTEST) -tags "$(MIN_TAGS),etcdconformance,etcdconformance_cluster" \
		-run '^TestCluster_' ./cluster/

# The `storage` suite: one Kubernetes minor's storage helpers, K8S_MINOR of versions.json, with that minor's store and client.
K8S_MINOR ?=
.PHONY: etcd-conformance-storage
etcd-conformance-storage:
	@test -n "$(K8S_MINOR)" || { echo "etcd-conformance-storage: set K8S_MINOR to a minor of test/etcdconformance/versions.json" >&2; exit 2; }
	set -a && . "$(abspath $(ETCD_CONFORMANCE_DIR))/etcd.env" && set +a && \
		cd test/etcdconformance/storage && $(GOTEST) -modfile="k8s/$(K8S_MINOR).mod" \
		-tags "$(MIN_TAGS),etcdconformance,etcdconformance_cluster,k8s_$(subst .,_,$(K8S_MINOR))" \
		-run '^TestStorageHelpers$$' .

# The `compaction` suite: the API server's compaction cycle raced on every node, with K8S_MINOR's client and compactor.
.PHONY: etcd-conformance-compaction
etcd-conformance-compaction:
	@test -n "$(K8S_MINOR)" || { echo "etcd-conformance-compaction: set K8S_MINOR to a minor of test/etcdconformance/versions.json" >&2; exit 2; }
	set -a && . "$(abspath $(ETCD_CONFORMANCE_DIR))/etcd.env" && set +a && \
		cd test/etcdconformance/storage && $(GOTEST) -modfile="k8s/$(K8S_MINOR).mod" \
		-tags "$(MIN_TAGS),etcdconformance,etcdconformance_cluster,k8s_$(subst .,_,$(K8S_MINOR))" \
		-run '^TestCompaction_' .

# Unit tests of the synthetic N+1 release behind the test-only qrdb_upgrade_probe tag (docs/rolling-upgrades/engineering.md).
UPGRADE_PROBE_PKGS := ./pkg/service ./pkg/store ./pkg/cluster/featuregate ./pkg/api/quic/wire
# With GO_TEST_PKGS set, the probe runs only the probe packages it names, and nothing when it names none.
UPGRADE_PROBE_SCOPED_PKGS = $(call go-scope-in,$(UPGRADE_PROBE_PKGS),$(patsubst %/,%,$(GO_SCOPE_ROOT)))
UPGRADE_PROBE_GOTEST = $(GOTEST) -tags "$(strip $(BUILD_TAGS)) qrdb_upgrade_probe"
# UPGRADE_PROBE_RUN is the probe's recipe line; test runs it after its own run.
UPGRADE_PROBE_RUN = $(if $(strip $(GO_TEST_PKGS)),$(if $(UPGRADE_PROBE_SCOPED_PKGS),$(UPGRADE_PROBE_GOTEST) $(UPGRADE_PROBE_SCOPED_PKGS),$(call go-scope-none,test-upgrade-probe)),$(UPGRADE_PROBE_GOTEST) $(UPGRADE_PROBE_PKGS))

.PHONY: test-upgrade-probe
test-upgrade-probe:
	$(UPGRADE_PROBE_RUN)

# The vanguard blocker probe; run it at every vanguard release (docs/api-server/architecture.md).
.PHONY: check-vanguard-probe
check-vanguard-probe:
	cd test/vanguardprobe && $(GO) test -count=1 ./...

# make cluster-proof soaks a running cluster under faults; make cluster-proof-check re-derives a bundle's verdict. Exit 0 proven, 1 violated, 2 invalid.
CLUSTERPROOF_BIN := bin/clusterproof
export PROOF_NODES PROOF_DURATION PROOF_NEMESIS PROOF_BUNDLE PROOF_WORKLOAD PROOF_TARGETS PROOF_SEED PROOF_SEAL

.PHONY: cluster-proof-bin
cluster-proof-bin:
	cd test/clusterproof && $(GO) build -tags "$(MIN_TAGS),clusterproof" -ldflags "-X main.version=$(BUILD_VERSION) -X main.gitCommit=$(GIT_COMMIT)" -o $(CURDIR)/$(CLUSTERPROOF_BIN) ./soak/cmd/clusterproof

.PHONY: cluster-proof
cluster-proof: cluster-proof-bin
	$(CLUSTERPROOF_BIN) run

.PHONY: cluster-proof-check
cluster-proof-check: cluster-proof-bin
	$(CLUSTERPROOF_BIN) check

# BOOT-01 in container mode against PROOF_INVENTORY; PROOF_KEEP=1 leaves the cluster running.
export PROOF_INVENTORY
export PROOF_KEEP

.PHONY: cluster-proof-boot
cluster-proof-boot:
	cd test/clusterproof && $(GOTEST) -tags "$(MIN_TAGS),clusterproof,clusterproof_container" -run '^TestBOOT01$$' ./container/

# The cluster proof on one machine, as the nightly clusterproof-soak job runs it.
CLUSTERPROOF_CI_DIR ?= $(CURDIR)/build/clusterproof-ci
CLUSTERPROOF_CI_NODES := node-1=192.0.2.11:63004,node-2=192.0.2.12:63004,node-3=192.0.2.13:63004
CLUSTERPROOF_CI_NEMESIS := disk-full,kill,partition-bridge,partition-isolate-leader,partition-majority-minority,pause
CLUSTERPROOF_CI_PROOF = PROOF_NODES=$(CLUSTERPROOF_CI_NODES) \
	PROOF_TARGETS=$(CLUSTERPROOF_CI_DIR)/targets.json \
	PROOF_WORKLOAD=$(CLUSTERPROOF_CI_DIR)/workload.json \
	PROOF_SEAL=none \
	PROOF_BUNDLE=$(CLUSTERPROOF_CI_DIR)/bundle \
	PROOF_DURATION=$(or $(PROOF_DURATION),30m) \
	PROOF_NEMESIS=$(or $(PROOF_NEMESIS),$(CLUSTERPROOF_CI_NEMESIS))

# The image the CI cluster's fault commands run in.
.PHONY: cluster-proof-fault-image
cluster-proof-fault-image:
	docker buildx build --load $(DEVCACHE_APT_SECRET) -f test/clusterproof/fault.Dockerfile -t clusterproof-fault:$(BUILD_VERSION) test/clusterproof

.PHONY: cluster-proof-ci
cluster-proof-ci:
	scripts/cluster-proof-ci.sh up $(CLUSTERPROOF_CI_DIR)
	$(MAKE) cluster-proof $(CLUSTERPROOF_CI_PROOF)
	$(MAKE) cluster-proof-check $(CLUSTERPROOF_CI_PROOF)

# Run one package's unit tests under the `make test` tags: make test-pkg PKG=./pkg/foo/...
.PHONY: test-pkg
test-pkg:
	@if [ -z "$(PKG)" ]; then \
		echo "usage: make test-pkg PKG=./pkg/foo/..."; \
		exit 1; \
	fi
	$(GOTEST) $(TAG_FLAG) $(PKG)

.PHONY: test-stubs
test-stubs:
	$(GOTEST) ./cmd/qrdb/...

.PHONY: test-config
test-config:
	$(GOTEST) $(TAG_FLAG) $(PKG_CONFIG)

.PHONY: test-dao
test-dao:
	$(GOTEST) $(TAG_FLAG) $(PKG_DAO)

.PHONY: test-service
test-service:
	$(GOTEST) $(TAG_FLAG) $(PKG_SERVICE)

.PHONY: test-store
test-store:
	$(GOTEST) $(TAG_FLAG) $(PKG_STORE)

.PHONY: test-rest
test-rest:
	$(GOTEST) $(TAG_FLAG) $(PKG_REST)

.PHONY: test-grpc
test-grpc:
	$(GOTEST) $(TAG_FLAG) $(PKG_GRPC)

.PHONY: test-server
test-server:
	$(GOTEST) $(TAG_FLAG) $(PKG_SERVER)

.PHONY: test-cmd
test-cmd:
	$(GOTEST) $(TAG_FLAG) $(PKG_CMD)

.PHONY: test-protocol
test-protocol:
	$(GOTEST) $(TAG_FLAG) $(PKG_PROTOCOL)

.PHONY: test-mvcc
test-mvcc:
	$(GOTEST) $(TAG_FLAG) $(PKG_MVCC)

.PHONY: test-watch
test-watch:
	$(GOTEST) $(TAG_FLAG) $(PKG_WATCH)

.PHONY: test-consistency
test-consistency:
	$(GOTEST) $(TAG_FLAG) $(PKG_CONSISTENCY)

.PHONY: test-lease
test-lease:
	$(GOTEST) $(TAG_FLAG) $(PKG_LEASE)

.PHONY: test-index
test-index:
	$(GOTEST) $(TAG_FLAG) $(PKG_INDEX)

.PHONY: test-engine
test-engine:
	$(GOTEST) $(TAG_FLAG) $(PKG_ENGINE)

# Index maintenance on the Raft apply path, benchmarked against representative shard shapes.
.PHONY: bench-engine
bench-engine:
	$(GO) test $(TAG_FLAG) -run '^$$' -bench=. -benchmem $(PKG_ENGINE)

# File engine commit benchmarks; run them on a real disk (TMPDIR), not tmpfs.
.PHONY: bench-storage-file
bench-storage-file: ## Benchmark file-engine commits and the standalone write path on a real disk
	$(GO) test $(TAG_FLAG) -run '^$$' -bench=. -benchmem $(PKG_STORAGE_FILE) ./pkg/backend/

# The standalone backend's serialized write path; run with -cpu at or above the core count.
.PHONY: bench-database
bench-database:
	$(GO) test $(TAG_FLAG) -run '^$$' -bench='BenchmarkStandaloneBackend' -benchmem $(PKG_DATABASE)

# Primary-key point-statement latency over the MySQL wire against table size (test/performance/SQL_PK_LATENCY.md).
SQLPK_TAGS := codec_json raft qrdb_sql qrdb_mysql qrdb_pgsql
SQLPK_BIN  := $(CURDIR)/bin/sqlpk
SQLPK_ARGS ?=

.PHONY: bench-sqlpk
bench-sqlpk:
	$(GOBUILD) -tags "$(SQLPK_TAGS)" -o $(SQLPK_BIN)/qrdbd ./cmd/qrdbd
	$(GOBUILD) -tags "$(SQLPK_TAGS)" -o $(SQLPK_BIN)/qrdb ./cmd/qrdb
	$(GO) run -tags benchmark ./test/performance/sqlpk -qrdbd $(SQLPK_BIN)/qrdbd -qrdb $(SQLPK_BIN)/qrdb $(SQLPK_ARGS)

# Run-modes benchmark: mode standalone against mode raft with one replica, the
# same binary, flags and disk (docs/run-modes/benchmark.md). RUNMODES_ARGS
# passes -clients, -runs, -ops, -duration, -work, -out, -workloads or -smoke.
RUNMODES_TAGS := codec_json raft qrdb_sql qrdb_mysql qrdb_vector
RUNMODES_BIN  := $(CURDIR)/bin/runmodes
RUNMODES_ARGS ?=

.PHONY: bench-run-modes
bench-run-modes:
	$(GOBUILD) -tags "$(RUNMODES_TAGS)" -o $(RUNMODES_BIN)/qrdbd ./cmd/qrdbd
	$(GO) run ./test/performance/runmodes/cmd/benchrunmodes -qrdbd $(RUNMODES_BIN)/qrdbd -commit "$$(git rev-parse HEAD 2>/dev/null)" $(RUNMODES_ARGS)

# bench-leasekeepalive measures LeaseKeepAlive round-trip latency against a 3-node cluster.
LEASEKEEPALIVE_ARGS ?=

.PHONY: bench-leasekeepalive
bench-leasekeepalive:
	$(GO) run -tags benchmark ./test/performance/leasekeepalive $(LEASEKEEPALIVE_ARGS)

.PHONY: test-timeseries
test-timeseries:
	$(GOTEST) $(TAG_FLAG) $(PKG_TIMESERIES)

.PHONY: test-writemode
test-writemode:
	$(GOTEST) $(TAG_FLAG) $(PKG_WRITEMODE)

.PHONY: test-batch
test-batch:
	$(GOTEST) $(TAG_FLAG) $(PKG_BATCH)

.PHONY: test-crypto-aesgcm
test-crypto-aesgcm:
	$(GOTEST) $(TAG_FLAG) $(PKG_CRYPTO_AESGCM)

.PHONY: test-crypto-mem
test-crypto-mem:
	$(GOTEST) $(TAG_FLAG) $(PKG_CRYPTO_MEM)

.PHONY: test-crypto-shamir
test-crypto-shamir:
	$(GOTEST) $(TAG_FLAG) $(PKG_CRYPTO_SHAMIR)

.PHONY: test-statemachine
test-statemachine:
	$(GOTEST) $(TAG_FLAG) $(PKG_STATEMACHINE)

.PHONY: test-seal
test-seal:
	$(GOTEST) $(TAG_FLAG) $(PKG_SEAL)

.PHONY: test-seal-kdf
test-seal-kdf:
	$(GOTEST) $(TAG_FLAG) $(PKG_SEAL_KDF)

.PHONY: test-ceremony
test-ceremony:
	$(GOTEST) $(TAG_FLAG) $(PKG_CEREMONY)

.PHONY: test-invite
test-invite:
	$(GOTEST) $(TAG_FLAG) $(PKG_INVITE)

.PHONY: test-custodian
test-custodian:
	$(GOTEST) $(TAG_FLAG) ./pkg/custodian/...

.PHONY: test-auth
test-auth:
	$(GOTEST) $(TAG_FLAG) ./pkg/auth/...

.PHONY: test-credentials
test-credentials:
	$(GOTEST) $(TAG_FLAG) $(PKG_CREDENTIALS)

.PHONY: test-tenant
test-tenant:
	$(GOTEST) $(TAG_FLAG) $(PKG_TENANT)

.PHONY: test-kvstore
test-kvstore:
	$(GOTEST) $(TAG_FLAG) $(PKG_KVSTORE)

.PHONY: test-storage
test-storage:
	$(GOTEST) $(TAG_FLAG) $(PKG_STORAGE)

.PHONY: test-storage-file
test-storage-file:
	$(GOTEST) $(TAG_FLAG) $(PKG_STORAGE_FILE)

.PHONY: test-shard
test-shard:
	$(GOTEST) $(TAG_FLAG) $(PKG_SHARD)

.PHONY: test-capabilities
test-capabilities:
	$(GOTEST) $(TAG_FLAG) $(PKG_CAPABILITIES)

.PHONY: test-permission
test-permission:
	$(GOTEST) $(TAG_FLAG) $(PKG_PERMISSION)

.PHONY: test-role
test-role:
	$(GOTEST) $(TAG_FLAG) $(PKG_ROLE)

.PHONY: test-auth-rbac
test-auth-rbac:
	$(GOTEST) $(TAG_FLAG) $(PKG_AUTH_RBAC)

.PHONY: test-auth-middleware
test-auth-middleware:
	$(GOTEST) $(TAG_FLAG) $(PKG_AUTH_MIDDLEWARE)

.PHONY: test-cert
test-cert:
	$(GOTEST) $(TAG_FLAG) $(PKG_CERT)

.PHONY: test-cli
test-cli:
	$(GOTEST) $(TAG_FLAG) $(PKG_CLI)

.PHONY: test-sql-provider
test-sql-provider:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_PROVIDER)

.PHONY: test-sql-engine
test-sql-engine:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_ENGINE)

.PHONY: test-sql-mysql
test-sql-mysql:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_MYSQL)

.PHONY: test-sql-pgsql
test-sql-pgsql:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_PGSQL)

.PHONY: test-sql-query
test-sql-query:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_QUERY)

.PHONY: test-sql-catalog
test-sql-catalog:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_CATALOG)

.PHONY: test-sql-privilege
test-sql-privilege:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_PRIVILEGE)

.PHONY: test-sql-pgcatalog
test-sql-pgcatalog:
	$(GOTEST) $(TAG_FLAG) $(PKG_SQL_PGCATALOG)

.PHONY: test-etcd
test-etcd:
	$(GOTEST) $(TAG_FLAG) $(PKG_ETCD)

.PHONY: test-database
test-database:
	$(GOTEST) $(TAG_FLAG) $(PKG_DATABASE)

.PHONY: test-quic
test-quic:
	$(GOTEST) $(TAG_FLAG) $(PKG_QUIC)

.PHONY: test-mcp
test-mcp:
	$(GOTEST) $(TAG_FLAG) $(PKG_MCP)

# FTS_TAGS adds qrdb_fts so the real pkg/fts implementation runs under -race.
FTS_TAGS := $(strip $(BUILD_TAGS)) qrdb_fts

.PHONY: test-fts
test-fts:
	$(GOTEST) -tags "$(FTS_TAGS)" $(PKG_FTS)

OBJSTORE_CLOUD_TAGS := $(strip $(BUILD_TAGS)) azureblob gcpstorage awss3

# The go-objstore cloud providers are default-off; this compiles the three cloud tags and runs the backup.destination stub e2e.
.PHONY: test-objstore-cloud
test-objstore-cloud:
	cd $(SDK_DIR) && $(GOTEST) -tags "$(OBJSTORE_CLOUD_TAGS)" -run '^TestBackupDestination_' ./node/

# print-optional-test-tags prints `<tag> <WITH_flag>=1` for each supported default-off build tag.
.PHONY: print-optional-test-tags
print-optional-test-tags:
	@echo "qrdb_fts WITH_QRDB_FTS=1"

.PHONY: test-sql
test-sql: test-sql-provider test-sql-engine test-sql-mysql test-sql-pgsql test-sql-query test-sql-catalog test-sql-privilege test-sql-pgcatalog

# test-sdk needs TAG_FLAG because the SDK's DAO tests need a codec, and codecs are behind build tags.
.PHONY: test-sdk
test-sdk:
	$(if $(strip $(GO_TEST_PKGS)),$(if $(GO_SCOPE_SDK),cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $(GO_SCOPE_SDK),$(call go-scope-none,test-sdk)),cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) ./...)

# update-public-surface regenerates the public-surface golden files (SPEC row
# public-surface-stability): the sdk/go exported API and the REST route table.
# Their tests (in the sdk and api-keys unit legs) fail on any change until the
# golden files are regenerated and committed.
.PHONY: update-public-surface
update-public-surface:
	cd $(SDK_DIR) && QRDB_UPDATE_GOLDEN=1 $(GO) test -count=1 -run TestExportedAPI_MatchesGolden ./internal/apisurface/
	QRDB_UPDATE_GOLDEN=1 $(GO) test -count=1 $(TAG_FLAG) -run TestRouteTable_MatchesGolden ./pkg/api/rest/

# format-fixtures writes the golden fixture of a versioned on-disk or
# replicated record format at its new version (SPEC row
# public-surface-stability). It only creates fixtures that do not exist yet;
# an existing fixture is never overwritten, so every old version stays
# checked in and its decode test keeps proving an upgrade reads it.
# Narrow it with FORMAT_PKGS=./pkg/<pkg>/.
FORMAT_PKGS ?= ./pkg/...
.PHONY: format-fixtures
format-fixtures:
	QRDB_WRITE_FORMAT_FIXTURES=1 $(GO) test -count=1 $(TAG_FLAG) -run 'Golden_Current' $(FORMAT_PKGS)

# The qrdbd integration-test harness, run on its own.
.PHONY: test-testutil-qrdbdharness
test-testutil-qrdbdharness: ## Run unit tests for the shared qrdbd test harness
	cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) $(SDK_PKG_QRDBDHARNESS)

# The headless qrdb CLI CI builds beside qrdbd (build-cli-headless).
QRDB_E2E_CLI := $(CURDIR)/bin/qrdb-cli

.PHONY: build-cli-headless
build-cli-headless:
	$(GOBUILD) -tags "qrdb_ts qrdb_vector" -o $(QRDB_E2E_CLI) ./cmd/qrdb

# Integration tests (run in the devcontainer with qrdbd and every protocol)

# Compose project name for the integration harness, unique per run.
INT_GOAL   := $(firstword $(foreach g,integration-test-% integration-down-%,$(patsubst $(g),%,$(filter $(g),$(MAKECMDGOALS)))))
INT_JOB_ID := $(if $(GITHUB_RUN_ID),-$(GITHUB_RUN_ID)-$(or $(GITHUB_RUN_ATTEMPT),1)$(if $(INT_GOAL),-$(INT_GOAL)))
INT_PROJECT ?= $(shell printf '%s' "qrdb-int-$$(hostname | tr -cd '[:alnum:]' | tail -c 16)$(INT_JOB_ID)" | tr '[:upper:]' '[:lower:]' | tr -cd '[:alnum:]_-')

# Integration tests run in a docker compose stack with every protocol enabled.
INT_COMPOSE := test/integration/api/docker-compose.yml

# The image the stack runs, under a per-run name namespaced like INT_PROJECT.
INT_IMAGE     := go-qrdb-int:$(INT_PROJECT)
INT_GPU_IMAGE := go-qrdb-int-gpu:$(INT_PROJECT)
export QRDB_INT_IMAGE     := $(INT_IMAGE)
export QRDB_INT_GPU_IMAGE := $(INT_GPU_IMAGE)

# integration-image names the integration image (docker-build-it; with
# IT_PREBUILT=1 the one CI loaded) $(INT_IMAGE) for this run. It builds no
# binary: the stack's qrdb-bin service compiles qrdbd and qrdb once per run,
# from the source in that image, with BUILD_TAGS (QRDB_BUILD_TAGS).
# integration-down removes the per-run name only; the image keeps its own.
.PHONY: integration-image
integration-image:
	@$(it-image-step); \
	docker tag '$(IT_IMAGE)' '$(INT_IMAGE)'

# int-build-bins compiles qrdbd and qrdb into the project's fresh qrdb-bin
# volume (run from test/integration/api, after the stage's `down -v`), so the
# suites always run binaries built from the tree under test.
int-build-bins = docker compose -p $(INT_PROJECT) run --rm qrdb-bin

# integration-test runs IT_CMD in the integration image under its hardened compose service and tears the project down.
IT_GOMAXPROCS ?=
IT_FEATURE ?=
IT_CMD     ?= $(if $(IT_FEATURE),$(call int_cmd,$(IT_FEATURE),$(IT_LEG)),$(GO) test -count=1 -v -timeout=$(INTEGRATION_GO_TIMEOUT) -p 1 -parallel $(CLUSTER_PARALLEL) -tags "$(INT_FEATURE_TAGS)" $(INT_TEST_DIR))

.PHONY: integration-test
integration-test:
	@if [ -n "$(IT_FEATURE)" ] && [ -z "$(strip $(call int_files,$(IT_FEATURE)))" ]; then \
		echo "==> integration-test IT_FEATURE=$(IT_FEATURE): no non-Docker integration test is mapped to this feature yet (see test/integration/features.mk)"; \
		exit 0; \
	fi; \
	if [ -n "$(IT_FEATURE)" ] && [ -z '$(call int_names,$(IT_FEATURE))' ]; then \
		echo "==> integration-test IT_FEATURE=$(IT_FEATURE): mapped files contain no Test function"; \
		exit 0; \
	fi; \
	$(if $(IT_FEATURE),$(call int_leg_check,$(IT_FEATURE),$(IT_LEG),integration-test)) \
	$(it-image-step); \
	echo "==> Running integration tests in $(IT_IMAGE) (project $(IT_PROJECT))..."; \
	status=0; \
	QRDB_IT_IMAGE='$(IT_IMAGE)' QRDB_IT_GOMAXPROCS='$(IT_GOMAXPROCS)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		run --rm integration $(IT_CMD) || status=$$?; \
	$(int-teardown-run) -q env QRDB_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		down --volumes || true; \
	exit $$status

# integration-test-docker runs the standalone and cluster stages one after another so they never share CPU.
.PHONY: integration-test-docker
integration-test-docker: integration-test-standalone integration-test-cluster
	@echo "==> All integration stages passed (standalone + cluster)."

# Standalone stage: the multi-protocol CLI suites against the single-node docker servers.
.PHONY: integration-test-standalone
integration-test-standalone: integration-image
	@echo "==> Running STANDALONE integration tests (multi-protocol CLI vs single-node servers)..."
	@cd test/integration/api && $(int-preclean) '$(INT_PROJECT)' docker compose -p $(INT_PROJECT)
	@cd test/integration/api && \
		$(int-build-bins) && \
		INTEGRATION_TEST_PKGS='./test/integration/api/...' \
		INTEGRATION_TAGS='$(INT_FEATURE_TAGS)' \
		docker compose -p $(INT_PROJECT) up --abort-on-container-exit integration-tests; \
		rc=$$?; \
		if [ $$rc -ne 0 ]; then $(MAKE) -s -C $(CURDIR) _integration-server-logs INT_PROJECT=$(INT_PROJECT); fi; \
		$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT); \
		exit $$rc

# Prints the server logs that --abort-on-container-exit does not show.
.PHONY: _integration-server-logs
_integration-server-logs:
	@cd test/integration/api && for svc in qrdbd qrdbd-shamir; do \
		echo "==> $$svc log (last 200 lines)"; \
		$(int-teardown-run) docker compose -p $(INT_PROJECT) logs --no-color --tail=200 "$$svc" || true; \
	done

# integration-down removes the run's stack and its per-run images.
#
# INT_TEARDOWN_TIMEOUT (#2149) bounds every integration teardown and pre-clean
# docker call, in seconds: a docker daemon that stops answering held a CI job
# until its job limit. int-teardown-run prefixes such a command: it runs it
# under `timeout -k 5 $(INT_TEARDOWN_TIMEOUT)`, prints `teardown: <command>
# timed out after <n>s` when the timeout fired (exit 124, or 137 after the
# KILL), and returns the command's status, which every caller still ignores,
# so a teardown never fails its target. A first argument -q discards the
# command's own output, never that line.
INT_TEARDOWN_TIMEOUT ?= 300
# INT_COMPOSE_FILES are the compose -f files integration-down tears down
# (empty: the base docker-compose.yml). A stage on an overlay passes its
# files, so the overlay's services and volumes (ollama-data) go too.
INT_COMPOSE_FILES ?=
int-teardown-run = int_td() { td_q=; if [ "$$1" = -q ]; then td_q=1; shift; fi; if [ -n "$$td_q" ]; then timeout -k 5 $(INT_TEARDOWN_TIMEOUT) "$$@" >/dev/null 2>&1; else timeout -k 5 $(INT_TEARDOWN_TIMEOUT) "$$@"; fi; td_rc=$$?; if [ $$td_rc -eq 124 ] || [ $$td_rc -eq 137 ]; then echo "teardown: $$* timed out after $(INT_TEARDOWN_TIMEOUT)s"; fi; return $$td_rc; }; int_td
# int-preclean is a stage's pre-clean (#2149): `$(int-preclean) <project>
# <compose command>` runs `<compose command> down -v` under
# int-teardown-run, then checks, each call bounded the same way, that the
# project has no container (`ps -a -q`) and no volume left. Only those
# calls' stdout is the inventory: a docker warning on stderr goes to the log
# and is never taken for a leftover. A timeout or a leftover fails the stage before it starts, with `pre-clean: project <p> is
# not clean (<reason>); stage not started`: an unbounded `up` or `run`
# against the same daemon, or a stage on stale volumes, is what it stops.
int-preclean = int_pc() { pc_p=$$1; shift; pc_why=; $(int-teardown-run) "$$@" down -v 2>/dev/null; pc_rc=$$?; if [ $$pc_rc -eq 124 ] || [ $$pc_rc -eq 137 ]; then pc_why="down -v timed out after $(INT_TEARDOWN_TIMEOUT)s"; fi; if [ -z "$$pc_why" ]; then pc_out=$$($(int-teardown-run) "$$@" ps -a -q); pc_rc=$$?; if [ $$pc_rc -eq 124 ] || [ $$pc_rc -eq 137 ]; then pc_why="ps timed out after $(INT_TEARDOWN_TIMEOUT)s"; elif [ $$pc_rc -ne 0 ]; then pc_why="ps failed (exit $$pc_rc): $$pc_out"; elif [ -n "$$pc_out" ]; then pc_why="containers left: $$(echo $$pc_out)"; fi; fi; if [ -z "$$pc_why" ]; then pc_out=$$($(int-teardown-run) docker volume ls -q --filter "label=com.docker.compose.project=$$pc_p"); pc_rc=$$?; if [ $$pc_rc -eq 124 ] || [ $$pc_rc -eq 137 ]; then pc_why="volume ls timed out after $(INT_TEARDOWN_TIMEOUT)s"; elif [ $$pc_rc -ne 0 ]; then pc_why="volume ls failed (exit $$pc_rc): $$pc_out"; elif [ -n "$$pc_out" ]; then pc_why="volumes left: $$(echo $$pc_out)"; fi; fi; if [ -n "$$pc_why" ]; then echo "pre-clean: project $$pc_p is not clean ($$pc_why); stage not started"; return 1; fi; }; int_pc
.PHONY: integration-down
integration-down:
	@cd test/integration/api && $(int-teardown-run) docker compose $(INT_COMPOSE_FILES) -p $(INT_PROJECT) down -v --remove-orphans || true
	@$(int-teardown-run) -q docker image rm $(INT_IMAGE) $(INT_GPU_IMAGE) || true

# integration-down-<feature> is integration-down for the names integration-test-<feature> derives.
.PHONY: integration-down-%
integration-down-%:
	@$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT)

# Cluster stage: the self-spawning single-node and 3-node Raft tests in ./test/integration.
INTEGRATION_RUN ?=
# The cluster stage's resource budget.
CLUSTER_CPUS ?= 8
CLUSTER_MEM_RESERVATION ?= 8g
CLUSTER_PARALLEL ?= 1
# INTEGRATION_GO_TIMEOUT is go test's -timeout for the package, read by the compose integration-tests service.
INTEGRATION_GO_TIMEOUT ?= 100m
.PHONY: integration-test-cluster
integration-test-cluster: integration-image
	@echo "==> Running CLUSTER integration tests (self-spawned single-node + 3-node clusters)..."
	@cd test/integration/api && $(int-preclean) '$(INT_PROJECT)' docker compose -p $(INT_PROJECT)
	@cpus=$$(./scripts/cluster-cpus.sh '$(CLUSTER_CPUS)') || exit 1; \
		cd test/integration/api && \
		$(int-build-bins) && \
		INTEGRATION_TEST_PKGS='./test/integration/' \
		INTEGRATION_TAGS='$(INT_FEATURE_TAGS)' \
		INTEGRATION_RUN='$(INTEGRATION_RUN)' \
		INTEGRATION_GO_TIMEOUT='$(INTEGRATION_GO_TIMEOUT)' \
		INTEGRATION_CPUS="$$cpus" \
		INTEGRATION_MEM_RESERVATION='$(CLUSTER_MEM_RESERVATION)' \
		INTEGRATION_PARALLEL='$(CLUSTER_PARALLEL)' \
		docker compose -p $(INT_PROJECT) up --abort-on-container-exit integration-tests; \
		rc=$$?; \
		if [ $$rc -ne 0 ]; then $(MAKE) -s -C $(CURDIR) _integration-server-logs INT_PROJECT=$(INT_PROJECT); fi; \
		$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT); \
		exit $$rc

# DAO stage: the real-binary GenericDAO suites.
DAO_RUN := ^TestDAO_
.PHONY: integration-test-dao
integration-test-dao:
	@$(MAKE) -s -C $(CURDIR) integration-test-cluster INT_PROJECT=$(INT_PROJECT) INTEGRATION_RUN='$(DAO_RUN)'

# Backward-compatible alias: the standalone multi-protocol suite.
.PHONY: integration-test-api
integration-test-api: integration-test-standalone

# GPU-accelerated integration tests.
INT_GPU_COMPOSE := test/integration/api/docker-compose.gpu.yml
HAS_GPU := $(shell command -v nvidia-smi >/dev/null 2>&1 && echo 1 || echo 0)

.PHONY: integration-test-gpu
# Builds the gpu stage, so it needs the same credential prelude as every image build.
integration-test-gpu: integration-image
	@echo "==> Running GPU integration tests (qrdbd + all protocols + NVIDIA GPU, build/docker/devcontainer/Dockerfile stage gpu)..."
	@cd test/integration/api && $(int-preclean) '$(INT_PROJECT)' docker compose -p $(INT_PROJECT)
	@$(stage-gomodauth) \
	set +e; \
	cd test/integration/api && \
		$(int-build-bins) && \
		docker compose -f docker-compose.yml -f docker-compose.gpu.yml -p $(INT_PROJECT) \
			up --build --abort-on-container-exit integration-tests; \
		rc=$$?; \
		$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT); \
		exit $$rc

# Auto-detecting variant: uses GPU when nvidia-smi is in PATH, CPU otherwise.
.PHONY: integration-test-auto
integration-test-auto:
ifeq ($(HAS_GPU),1)
	@echo "==> NVIDIA GPU detected — running GPU-accelerated integration tests..."
	@$(MAKE) integration-test-gpu
else
	@echo "==> No NVIDIA GPU detected — falling back to CPU integration tests..."
	@$(MAKE) integration-test-docker
endif

# Run integration tests locally (requires running qrdbd server with all protocols).
.PHONY: integration-test-local
integration-test-local:
	$(GOTEST) -tags integration -timeout=25m ./test/integration/...

# Per-feature integration targets: make integration-test-<feature>, selected from test/integration/features.mk.
INT_FEATURE_TAGS = $(LINT_TAGS),integration

# INT_FEATURES is every feature whose features.mk entry maps at least one file.
INT_FEATURES = $(sort $(subst _,-,$(patsubst INTTEST_%,%,$(foreach v,$(filter INTTEST_%,$(.VARIABLES)),$(if $(strip $($(v))),$(v))))))

.PHONY: print-integration-features
print-integration-features:
	@printf '%s\n' $(INT_FEATURES)

# print-integration-feature-map prints each feature and the test/integration files it selects.
.PHONY: print-integration-feature-map
print-integration-feature-map:
	@$(foreach f,$(INT_FEATURES),printf '%s %s\n' '$(f)' '$(notdir $(call int_files,$(f)))';)

# integration-test-feature is the recipe behind every per-feature target: make integration-test-feature FEATURE=<docs folder name>
int_var   = $(subst -,_,$(1))
int_files = $(addprefix $(INT_TEST_DIR)/,$(strip $(INTTEST_$(call int_var,$(1)))))
int_dirs  = $(sort $(patsubst %/,%,$(dir $(call int_files,$(1)))))
INT_TEST_NAME_SED := s/^func \(Test[A-Za-z0-9_]*\)[(].*/\1/p
int_names = $(if $(call int_files,$(1)),$(shell sed -n '$(INT_TEST_NAME_SED)' $(call int_files,$(1)) | paste -sd '|' -))
int_tags  = $(INT_FEATURE_TAGS)$(if $(strip $(INTTAGS_$(call int_var,$(1)))),$(comma)$(strip $(INTTAGS_$(call int_var,$(1)))))
int_cmd   = $(INT_GOTEST) -tags "$(call int_tags,$(1))" -run '^($(call int_sel,$(1),$(2)))$$' $(call int_dirs,$(1))

# Integration legs (#2418): a feature whose suite one CI job cannot run in
# about 6.5 minutes of go test is split by test name, by measured time.
# IT_LEGS_<feature> names its legs; IT_LEG_<feature>_<leg> lists the Test
# functions that leg runs. Every split feature also has the leg `rest`, which
# no IT_LEGS_ names: it runs every test of the feature no other leg lists, so
# a test added to the feature always runs, and each test runs in exactly one
# leg. IT_LEG=<leg> runs one leg of IT_FEATURE (integration-test) or FEATURE
# (integration-test-feature); integration-test-features takes a leg as
# <feature>:<leg> and runs it under the compose project
# $(IT_PROJECT)-<feature>-<leg>. test/buildgates/feature_jobs_gate_test.go
# holds the legs to that partition and CI to one job entry per leg.
# The seconds are each test's go test time in merge_group run 49353923830.
IT_LEG ?=
# clustering (18.0 min of go test in one job): rest takes the remainder,
# TestRollingUpgrade_VersionGapRefused_CLI (23.9 s), TestCluster_FullRestart_DataSurvives
# (17.8 s), TestAdminStateHash_CLI_ReplicasAgree (15.2 s) and shorter tests.
IT_LEGS_clustering := roll-forward upgrade membership
# 284.5 s
IT_LEG_clustering_roll_forward := TestRollingUpgrade_RollForward_CLI
# 105.0 + 74.0 + 58.3 + 41.6 = 278.9 s
IT_LEG_clustering_upgrade      := TestRollingUpgrade_MixedCluster_CLI TestRollingUpgrade_RollBackBeforeActivation_CLI \
                                  TestRollingUpgrade_EnrolmentAcrossVersions_CLI TestRollingUpgrade_KeyDeliveryAcrossVersions_CLI
# 68.5 + 55.9 + 51.6 + 40.3 + 22.0 + 19.0 = 257.3 s
IT_LEG_clustering_membership   := TestLeaderTransfer_PerProtocol TestJoin_BootstrapSuites TestT9_PreActivationGating \
                                  TestAdminCluster_CLI_PerProtocol TestRollingUpgrade_EnrolmentWithoutLeases_CLI \
                                  TestCluster_ForwardedWriteSurvivesRestart
# barrier-seal: the cluster-wide enable-encryption tests (92.3 + 62.3 + 50.8 +
# 45.3 + 39.2 = 289.9 s); rest takes the cluster seal, CLI and SDK tests.
IT_LEGS_barrier_seal := enable-encryption
IT_LEG_barrier_seal_enable_encryption := TestClusterEnableEncryption_Rolling_RF3 TestClusterEnableEncryption_TenantScope_RF3 \
                                         TestClusterEnableEncryption_Rolling_RF3_CoordinatorRestart \
                                         TestClusterEnableEncryption_Rolling_RF3_RetryAfterLeaderChange \
                                         TestClusterEnableEncryption_SystemScope_RF3
# multi-tenancy: the multi-node tests (isolation Raft, the FIPS floor on a
# cluster, the strict home store: 44.2 + 36.5 + 34.7 + 31.8 + 30.1 + 28.6 +
# 26.0 s and the shorter IsolationRaft ones); rest takes the tenant CLI tests.
IT_LEGS_multi_tenancy := cluster
IT_LEG_multi_tenancy_cluster := TestIsolationRaft_EndToEnd TestIsolationRaftDedicatedWAL_EndToEnd \
                                TestIsolationRaft_Rebalance_Move TestIsolationRaft_Rebalance_Move_SubmittedFromNonMember \
                                TestIsolationRaft_Scale_Foundation TestIsolationRaft_Scale_RestartSurvival \
                                TestIsolationRaft_ShardIDs_UniqueAcrossNodes TestIsolationRaft_ShardIDs_DroppedIDNotReusedThroughAnotherNode \
                                TestTenant_StrictHome_AuthenticatesOnEveryNode TestCluster_FIPSFounderAbsent_NodeRefusesToServe \
                                TestCluster_FIPSRestart_FloorAlreadyStrict

# int_legs is feature $(1)'s legs (none for a feature run whole); int_leg_list
# the tests IT_LEG_ lists for leg $(2); int_named every test a named leg lists.
int_split    = $(strip $(IT_LEGS_$(call int_var,$(1))))
int_legs     = $(if $(call int_split,$(1)),$(call int_split,$(1)) rest)
int_leg_list = $(strip $(IT_LEG_$(call int_var,$(1))_$(call int_var,$(2))))
int_named    = $(strip $(foreach l,$(call int_split,$(1)),$(call int_leg_list,$(1),$(l))))
# int_leg_words is the tests feature $(1) runs in leg $(2), all of them for no
# leg; int_sel joins them into the -run alternation.
int_leg_words = $(if $(2),$(if $(filter rest,$(2)),$(filter-out $(call int_named,$(1)),$(subst |, ,$(call int_names,$(1)))),$(filter $(call int_leg_list,$(1),$(2)),$(subst |, ,$(call int_names,$(1))))),$(subst |, ,$(call int_names,$(1))))
int_sel       = $(subst $(space),|,$(strip $(call int_leg_words,$(1),$(2))))
# int_leg_check is the recipe text that refuses leg $(2) unless feature $(1) has it ($(3) names the target).
int_leg_check = $(if $(2),$(if $(filter $(2),$(call int_legs,$(1))),,echo "==> $(3): $(1) has no leg $(2) (make -s print-integration-legs)"; exit 2;))
# INT_LEGS is every leg, as <feature>:<leg>.
INT_LEGS = $(foreach f,$(INT_FEATURES),$(addprefix $(f):,$(call int_legs,$(f))))

# print-integration-legs prints each leg as `<feature>:<leg> <test> ...`: the
# tests IT_LEG_ lists for a named leg, the tests the rest leg runs for rest.
.PHONY: print-integration-legs
print-integration-legs:
	@$(foreach f,$(INT_FEATURES),$(foreach l,$(call int_legs,$(f)),printf '%s\n' '$(f):$(l) $(if $(filter rest,$(l)),$(call int_leg_words,$(f),$(l)),$(call int_leg_list,$(f),$(l)))';))

.PHONY: integration-test-feature
integration-test-feature:
	@test -n "$(FEATURE)" || { echo "integration-test-feature: FEATURE=<feature> is required"; exit 2; }
	@if [ -z "$(strip $(call int_files,$(FEATURE)))" ]; then \
		echo "==> integration-test-$(FEATURE): no non-Docker integration test is mapped to this feature yet (see test/integration/features.mk)"; \
		exit 0; \
	fi; \
	if [ -z '$(call int_names,$(FEATURE))' ]; then \
		echo "==> integration-test-$(FEATURE): mapped files contain no Test function"; \
		exit 0; \
	fi; \
	$(call int_leg_check,$(FEATURE),$(IT_LEG),integration-test-$(FEATURE)) \
	echo "==> integration-test-$(FEATURE)$(if $(IT_LEG), leg $(IT_LEG)): running $(call int_leg_words,$(FEATURE),$(IT_LEG))"; \
	$(call int_cmd,$(FEATURE),$(IT_LEG))

.PHONY: integration-test-%
integration-test-%:
	@$(MAKE) -s -C $(CURDIR) integration-test-feature FEATURE=$*

# integration-test-features runs every feature in IT_FEATURES, each to its
# end whatever an earlier one did, and fails naming every feature that failed.
# In the integration image (IT_FEATURES_IN=image) each feature runs under a
# compose project of its own, $(IT_PROJECT)-<feature>, torn down by
# docker-down-it as soon as the feature ends, so the features of one CI job
# share no stack, volume or teardown, as if each had a job of its own (#2180).
# On GitHub Actions each feature's output is a log group named for it.
# An entry <feature>:<leg> runs that leg of a split feature (IT_LEGS_), under
# the project $(IT_PROJECT)-<feature>-<leg>.
IT_FEATURES    ?=
IT_FEATURES_IN ?= host
it_features_goal.host  = integration-test-feature FEATURE
it_features_goal.image = integration-test IT_FEATURE
it_features_args.image = IT_PROJECT='$(IT_PROJECT)-'$$p
it_features_down.host  = :
it_features_down.image = $(MAKE) -s -C $(CURDIR) docker-down-it IT_PROJECT='$(IT_PROJECT)-'$$p IT_FEATURES=

.PHONY: integration-test-features
integration-test-features:
	@test -n "$(strip $(IT_FEATURES))" || { echo "integration-test-features: IT_FEATURES=\"<feature> ...\" is required"; exit 2; }
	@test -n "$(it_features_goal.$(IT_FEATURES_IN))" || { echo "integration-test-features: IT_FEATURES_IN=$(IT_FEATURES_IN); want host or image"; exit 2; }
	@summary=''; failed=''; \
	for f in $(IT_FEATURES); do \
		start=$$(date +%s); \
		[ "$${GITHUB_ACTIONS:-}" != true ] || echo "::group::integration-test-features: $$f"; \
		feat=$${f%%:*}; leg=$${f#"$$feat"}; leg=$${leg#:}; p=$$feat$${leg:+-$$leg}; \
		case ' $(INT_FEATURES) $(INT_LEGS) ' in \
		*" $$f "*) rc=0; $(MAKE) -s -C $(CURDIR) $(it_features_goal.$(IT_FEATURES_IN))=$$feat IT_LEG=$$leg $(it_features_args.$(IT_FEATURES_IN)) || rc=$$?; \
			$(it_features_down.$(IT_FEATURES_IN));; \
		*) echo "==> integration-test-features: $$f is not a feature with integration tests, nor a leg of a split one (make -s print-integration-features, print-integration-legs)"; rc=2;; \
		esac; \
		secs=$$(( $$(date +%s) - start )); \
		[ "$${GITHUB_ACTIONS:-}" != true ] || echo "::endgroup::"; \
		if [ $$rc -eq 0 ]; then res=PASS; else res=FAIL; failed="$$failed $$f"; fi; \
		echo "==> integration-test-features: $$res $$f $${secs}s"; \
		summary="$$summary  $$res $$f $${secs}s\n"; \
	done; \
	echo "==> integration-test-features summary ($(IT_FEATURES_IN)):"; \
	printf '%b' "$$summary"; \
	if [ -n "$$failed" ]; then \
		echo "==> integration-test-features: FAILED:$$failed"; \
		[ "$${GITHUB_ACTIONS:-}" != true ] || echo "::error title=integration-test-features::FAILED:$$failed"; \
		exit 1; \
	fi; \
	echo "==> integration-test-features: all $(words $(IT_FEATURES)) passed"

# Benchmarks (run in the devcontainer)

# Public target: build devcontainer image and run fair KV benchmarks inside it.
.PHONY: bench-qrdb-kv
bench-qrdb-kv:
	@$(stage-gomodauth) \
	docker compose -f $(COMPOSE_FILE) run --rm --build -e KV_BENCHTIME=$(KV_BENCHTIME) benchmark make _bench-qrdb-kv-fair

# Internal target: executed inside the devcontainer. Not intended for host use.
.PHONY: _bench-qrdb-kv-fair
_bench-qrdb-kv-fair:
	$(GOTEST) -tags benchmark -bench=. -benchtime=$(KV_BENCHTIME) ./test/performance/qrdb/...

# Run native QUIC KV benchmarks only.
.PHONY: bench-qrdb-kv-quic
bench-qrdb-kv-quic: _kvcompare-build
	cd test/performance && QUICRAFT_ROOT="$(QUICRAFT_ROOT)" ./kvcompare --benchtime=$(KV_BENCHTIME) quic

# Build the kvcompare orchestrator from go-qrdb's own source tree.
.PHONY: _kvcompare-build
_kvcompare-build:
	cd "$(CURDIR)/test/performance/cmd/kvcompare" && $(GO) build -a -o "$(CURDIR)/test/performance/kvcompare" .

# Run QRDB etcd API vs real etcd comparison via kvcompare orchestrator.
.PHONY: bench-etcd-compare
bench-etcd-compare: _kvcompare-build
	cd test/performance && QUICRAFT_ROOT="$(QUICRAFT_ROOT)" ./kvcompare --benchtime=$(KV_BENCHTIME) etcd-compare

# Run QRDB etcd API benchmarks only (no real etcd server needed).
.PHONY: bench-etcd-qrdb
bench-etcd-qrdb: _kvcompare-build
	cd test/performance && QUICRAFT_ROOT="$(QUICRAFT_ROOT)" ./kvcompare --benchtime=$(KV_BENCHTIME) qrdb-etcd

# Run real etcd server benchmarks only.
.PHONY: bench-etcd-server
bench-etcd-server: _kvcompare-build
	cd test/performance && QUICRAFT_ROOT="$(QUICRAFT_ROOT)" ./kvcompare --benchtime=$(KV_BENCHTIME) etcd

# Run perf-docs: full fair comparison with SVG charts and markdown report, then update docs.
.PHONY: perf-docs
perf-docs: _kvcompare-build
	cd test/performance && QUICRAFT_ROOT="$(QUICRAFT_ROOT)" ./kvcompare \
		--benchtime=$(KV_BENCHTIME) --chart-dir charts --report RESULTS.md fair

# Coverage

# check-coverage fails when a profile's total is below COVER_MIN or missing.
define check-coverage
	@COVERAGE=$$($(GO) tool cover -func=$(1) | awk '$$1 == "total:" { sub(/%$$/, "", $$NF); print $$NF }'); \
	if ! awk -v c="$${COVERAGE}" 'BEGIN { exit !(c ~ /^[0-9]+(\.[0-9]+)?$$/) }'; then \
		echo "FAIL: $(2) coverage profile $(1) has no total to compare"; \
		exit 1; \
	fi; \
	echo "$(2) coverage: $${COVERAGE}%"; \
	if awk -v c="$${COVERAGE}" -v m="$(COVER_MIN)" 'BEGIN { exit !(c + 0 < m + 0) }'; then \
		echo "FAIL: $(2) coverage $${COVERAGE}% is below minimum $(COVER_MIN)%"; \
		exit 1; \
	fi
endef

# The coverage gate: a repo-wide floor plus a per-package ratchet (test/tools/coverratchet).
COVER_BASELINE     := test/coverage-baseline.txt
COVER_TOLERANCE    := 1.0
COVER_EXCLUDE_PKGS := github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest,github.com/jeremyhahn/go-qrdb/pkg/index/indextest,github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest,github.com/jeremyhahn/go-qrdb/pkg/auth/authtest,github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest,github.com/jeremyhahn/go-qrdb/pkg/api/dbwire/dbwiretest,github.com/jeremyhahn/go-qrdb/pkg/service/servicetest,github.com/jeremyhahn/go-qrdb/pkg/pin/pintest,github.com/jeremyhahn/go-qrdb/pkg/authfactors/factortest,github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest,github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest,github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest,github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest,github.com/jeremyhahn/go-qrdb/pkg/cert/certtest,github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest,github.com/jeremyhahn/go-qrdb/pkg/dek/dektest,github.com/jeremyhahn/go-qrdb/pkg/initproof/initprooftest,github.com/jeremyhahn/go-qrdb/pkg/syncwatch/syncwatchtest,github.com/jeremyhahn/go-qrdb/pkg/store/storetest,github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest,github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest,github.com/jeremyhahn/go-qrdb/pkg/database/databasetest,github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/vlogtest,github.com/jeremyhahn/go-qrdb/sdk/go/transport/closedidletest
# The baseline is measured under BUILD_TAGS and records them in its `# build-tags:` line.
COVER_RATCHET       = $(GO) run ./test/tools/coverratchet -profile $(COVER_DIR)/total.out -baseline $(COVER_BASELINE) -exclude "$(COVER_EXCLUDE_PKGS)" -tags "$(strip $(BUILD_TAGS))"

# Coverage runs in legs, COVER_LEGS: make coverage-leg COVER_LEG=<leg> writes $(COVER_DIR)/leg-<leg>.out.
COVER_LEGS      := $(UNIT_LEGS)
# COVER_SUBPROCESS_LEG also runs scripts/coverage-merge-subprocess.sh, beside its own bulk run, and appends
# that profile to its own; every other leg, `rest` included, excludes those packages. It is `powerloss`,
# the leg of one package (#2179 review: under `rest` the subprocess run kept `rest` the longest unit job;
# #2420: beside storage's bulk run, storage was the longest coverage job).
# COVER_SUBPROCESS_JOBS bounds how many of those packages build and run at once, so the leg's bulk run
# keeps CPU on a 4-vCPU hosted runner (with all nine at once its compile was CPU-starved).
COVER_SUBPROCESS_LEG  := powerloss
COVER_SUBPROCESS_JOBS := 2
COVER_ROOT_PKGS := ./pkg/... ./cmd/... ./internal/...

.PHONY: print-coverage-legs
print-coverage-legs:
	@printf '%s\n' $(COVER_LEGS)

# print-cover-subprocess-leg prints the coverage leg that runs scripts/coverage-merge-subprocess.sh.
.PHONY: print-cover-subprocess-leg
print-cover-subprocess-leg:
	@printf '%s\n' $(COVER_SUBPROCESS_LEG)

# print-cover-root-pkgs prints the root module's package patterns the coverage suite measures.
.PHONY: print-cover-root-pkgs
print-cover-root-pkgs:
	@printf '%s\n' $(COVER_ROOT_PKGS)

# print-coverage-leg-packages prints the import paths COVER_LEG measures.
.PHONY: print-coverage-leg-packages
print-coverage-leg-packages:
	@$(call unit-leg-check,$(COVER_LEG),COVER_LEG)
	@set -e; \
	sub=$$(./scripts/coverage-merge-subprocess.sh --list); \
	cd $(call unit-leg-dir,$(COVER_LEG)); \
	case "$(COVER_LEG)" in \
	rest) all=$$($(GO) list $(TAG_FLAG) $(COVER_ROOT_PKGS)); taken=$$($(call unit-leg-taken,rest)) ;; \
	sdk) all=$$($(GO) list $(TAG_FLAG) ./...); taken=$$($(call unit-leg-taken,sdk)) ;; \
	*) all=$$($(GO) list $(TAG_FLAG) $(UNIT_LEG_$(COVER_LEG))); taken= ;; \
	esac; \
	$(call go-scope-keep,$(COVER_LEG)) \
	printf '%s\n' "$$all" | grep -v -e '/proto/' -e '/sdk/go/examples/' | grep -vxF -e "$$sub" -e "$$taken" || true

# go-scope-keep, with GO_TEST_PKGS set, keeps in $$all the import paths of the packages GO_TEST_PKGS
# names in leg $(1)'s module (go list -e: a package the change deleted selects nothing).
go-scope-sel  = $(if $(filter $(1),$(UNIT_SDK_LEGS) sdk),$(GO_SCOPE_SDK),$(GO_SCOPE_ROOT))
go-scope-keep = $(if $(strip $(GO_TEST_PKGS)),sel=$$($(if $(call go-scope-sel,$(1)),$(GO) list -e $(TAG_FLAG) $(call go-scope-sel,$(1)))); \
	all=$$(printf '%s\n' "$$all" | grep -xF -e "$$sel" || true);)

# print-coverage-subprocess-scope prints the packages of coverage-merge-subprocess.sh --list that
# GO_TEST_PKGS names: with GO_TEST_PKGS set, the COVER_SUBPROCESS_LEG leg runs that script only if one is named.
.PHONY: print-coverage-subprocess-scope
print-coverage-subprocess-scope:
	@set -e; \
	sub=$$(./scripts/coverage-merge-subprocess.sh --list); \
	sel=$$($(if $(GO_SCOPE_ROOT),$(GO) list -e $(TAG_FLAG) $(GO_SCOPE_ROOT))); \
	printf '%s\n' "$$sub" | grep -xF -e "$$sel" || true

# coverage-leg runs one leg under -race and writes its profile. With GO_TEST_PKGS set, a leg that
# runs none of its packages writes a profile of the mode line alone and succeeds.
# COVER_LEG_MAKE runs the leg's print targets. The recipe names it, not $(MAKE) itself, so that
# `make -n coverage-leg` prints the recipe instead of running it (make runs a recipe line that
# names $(MAKE) even under -n, and the nested print targets then print commands, not packages).
COVER_LEG_MAKE = $(MAKE) -s --no-print-directory
.PHONY: coverage-leg
coverage-leg: | _cover-dir
	@$(call unit-leg-check,$(COVER_LEG),COVER_LEG)
	@set -e; \
	pkgs=$$($(COVER_LEG_MAKE) print-coverage-leg-packages COVER_LEG=$(COVER_LEG)); \
	sub=$(if $(filter $(COVER_SUBPROCESS_LEG),$(COVER_LEG)),$(if $(strip $(GO_TEST_PKGS)),$$($(COVER_LEG_MAKE) print-coverage-subprocess-scope),all)); \
	out=$(CURDIR)/$(COVER_DIR)/leg-$(COVER_LEG).out; \
	rm -f "$$out" "$$out.part"; \
	$(if $(strip $(GO_TEST_PKGS)),if [ -z "$$pkgs$$sub" ]; then printf 'mode: atomic\n' > "$$out"; echo "coverage-leg: leg $(COVER_LEG) runs none of GO_TEST_PKGS; nothing to run"; exit 0; fi,if [ -z "$$pkgs" ]; then echo "coverage-leg: leg $(COVER_LEG) names no package" >&2; exit 1; fi); \
	sub_rc=0; \
	if [ -n "$$sub" ]; then \
		COVERAGE_MERGE_TAGS="$(strip $(BUILD_TAGS))" COVERAGE_MERGE_TIMEOUT="$(GOTEST_TIMEOUT)" COVERAGE_MERGE_JOBS="$(COVER_SUBPROCESS_JOBS)" ./scripts/coverage-merge-subprocess.sh --run $(COVER_DIR)/subprocess.out > $(COVER_DIR)/subprocess.log 2>&1 & sub_pid=$$!; \
	fi; \
	rc=0; if [ -n "$$pkgs" ]; then (cd $(call unit-leg-dir,$(COVER_LEG)) && $(COVER_GOTEST) $(TAG_FLAG) $(call unit-leg-filter,$(COVER_LEG)) -coverprofile="$$out.part" $$pkgs) || rc=$$?; fi; \
	if [ -n "$$sub" ]; then wait $$sub_pid || sub_rc=$$?; cat $(COVER_DIR)/subprocess.log; fi; \
	if [ $$rc -ne 0 ] || [ $$sub_rc -ne 0 ]; then echo "coverage-leg $(COVER_LEG): test run exit $$rc, subprocess run exit $$sub_rc" >&2; exit 1; fi; \
	if [ -n "$$sub" ]; then \
		if [ -s "$$out.part" ]; then tail -n +2 $(COVER_DIR)/subprocess.out >> "$$out.part"; else cp $(COVER_DIR)/subprocess.out "$$out.part"; fi; \
	fi; \
	mv "$$out.part" "$$out"

# COVERAGE_CONCAT joins the leg profiles into total.out after checking each. With GO_TEST_PKGS set,
# a leg that ran none of the packages has a profile of its mode line alone.
define COVERAGE_CONCAT
	set -e; mode=; \
	rm -f $(COVER_DIR)/total.out $(COVER_DIR)/total.out.part; \
	for l in $(COVER_LEGS); do \
		f=$(COVER_DIR)/leg-$$l.out; \
		if [ ! -s "$$f" ]; then echo "coverage-merge: $$f is missing or empty: leg $$l did not pass" >&2; exit 1; fi; \
		m=$$(head -1 "$$f"); \
		case "$$m" in "mode: "*) ;; *) echo "coverage-merge: $$f has no mode header" >&2; exit 1 ;; esac; \
		if [ -z "$$mode" ]; then mode=$$m; printf '%s\n' "$$m" > $(COVER_DIR)/total.out.part; \
		elif [ "$$m" != "$$mode" ]; then echo "coverage-merge: $$f is '$$m', not '$$mode'" >&2; exit 1; fi; \
		tail -n +2 "$$f" >> $(COVER_DIR)/total.out.part; \
	done; \
	$(if $(strip $(GO_TEST_PKGS)),if [ "$$(wc -l < $(COVER_DIR)/total.out.part)" -le 1 ]; then rm -f $(COVER_DIR)/total.out.part; echo "coverage-merge: no leg ran a package of GO_TEST_PKGS; nothing to gate"; exit 0; fi;) \
	mv $(COVER_DIR)/total.out.part $(COVER_DIR)/total.out
endef

# COVER_SCOPED_BASELINE is the baseline cut to the packages total.out measured: with GO_TEST_PKGS
# set, the per-package floors apply to the packages that ran. COVER_RATCHET_SCOPED passes -scoped:
# the total of a subset is not the repo-wide total, so COVER_MIN holds each package absent from the
# baseline, not that total (a baselined package below COVER_MIN that holds its number passes).
COVER_SCOPED_BASELINE := $(COVER_DIR)/baseline-scoped.txt
COVER_SCOPE_BASELINE   = awk 'NR == FNR { if (FNR > 1) { p = $$1; sub(/:[^:]*$$/, "", p); sub(/\/[^\/]*$$/, "", p); ran[p] = 1 }; next } /^\#/ || NF == 0 || ($$1 in ran)' $(COVER_DIR)/total.out $(COVER_BASELINE) > $(COVER_SCOPED_BASELINE)
COVER_RATCHET_SCOPED   = $(GO) run ./test/tools/coverratchet -profile $(COVER_DIR)/total.out -baseline $(COVER_SCOPED_BASELINE) -exclude "$(COVER_EXCLUDE_PKGS)" -tags "$(strip $(BUILD_TAGS))" -discovery-floor 1 -scoped

# coverage-merge gates the merged leg profiles.
.PHONY: coverage-merge
coverage-merge: | _cover-dir
	@$(COVERAGE_CONCAT)
	$(if $(strip $(GO_TEST_PKGS)),@if [ -s $(COVER_DIR)/total.out ]; then $(COVER_SCOPE_BASELINE) && $(COVER_RATCHET_SCOPED) -min $(COVER_MIN) -tolerance $(COVER_TOLERANCE); fi,$(COVER_RATCHET) -min $(COVER_MIN) -tolerance $(COVER_TOLERANCE))

# _coverage-legs runs every leg and fails if any did.
.PHONY: _coverage-legs
_coverage-legs: | _cover-dir
	@rm -f $(COVER_DIR)/leg-*.out; \
	failed=; \
	for l in $(COVER_LEGS); do \
		$(MAKE) --no-print-directory coverage-leg COVER_LEG=$$l || failed="$$failed $$l"; \
	done; \
	if [ -n "$$failed" ]; then echo "coverage: failed legs:$$failed" >&2; exit 1; fi

# The package set is the one the baseline is generated from.
.PHONY: coverage
coverage: | _cover-dir
	@$(MAKE) --no-print-directory _coverage-legs
	@$(MAKE) --no-print-directory coverage-merge

# Regenerate the baseline from a fresh `make coverage` profile.
.PHONY: coverage-baseline
coverage-baseline: | _cover-dir
	$(if $(strip $(GO_TEST_PKGS)),@echo "coverage-baseline: the baseline is measured over every package; unset GO_TEST_PKGS" >&2; exit 1)
	@$(MAKE) --no-print-directory _coverage-legs
	@$(COVERAGE_CONCAT)
	$(COVER_RATCHET) -write

# coverage-fts measures pkg/fts with qrdb_fts against its own baseline.
FTS_COVER_BASELINE := test/coverage-baseline-fts.txt

.PHONY: coverage-fts
coverage-fts: | _cover-dir
	$(GOTEST) -tags "$(FTS_TAGS)" -coverprofile=$(COVER_DIR)/fts.out $(PKG_FTS)
	$(GO) run ./test/tools/coverratchet -profile $(COVER_DIR)/fts.out -baseline $(FTS_COVER_BASELINE) -tags "$(FTS_TAGS)" -min $(COVER_MIN) -discovery-floor 1

# Regenerate test/coverage-baseline-fts.txt after raising pkg/fts coverage.
.PHONY: coverage-fts-baseline
coverage-fts-baseline: | _cover-dir
	$(GOTEST) -tags "$(FTS_TAGS)" -coverprofile=$(COVER_DIR)/fts.out $(PKG_FTS)
	$(GO) run ./test/tools/coverratchet -profile $(COVER_DIR)/fts.out -baseline $(FTS_COVER_BASELINE) -tags "$(FTS_TAGS)" -discovery-floor 1 -write

# The coverage gate's own tests.
.PHONY: test-coverratchet
test-coverratchet:
	$(GOTEST) ./test/tools/coverratchet/...

# scripts/coverage-merge-subprocess.sh's own tests.
.PHONY: test-coverage-merge-subprocess
test-coverage-merge-subprocess:
	@GO="$(GO)" ./scripts/coverage-merge-subprocess_test.sh

.PHONY: coverage-config
coverage-config: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/config.out $(PKG_CONFIG)
	$(call check-coverage,$(COVER_DIR)/config.out,config)

.PHONY: coverage-dao
coverage-dao: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/dao.out $(PKG_DAO)
	$(call check-coverage,$(COVER_DIR)/dao.out,dao)

.PHONY: coverage-service
coverage-service: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/service.out $(PKG_SERVICE)
	$(call check-coverage,$(COVER_DIR)/service.out,service)

.PHONY: coverage-store
coverage-store: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/store.out $(PKG_STORE)
	$(call check-coverage,$(COVER_DIR)/store.out,store)

.PHONY: coverage-rest
coverage-rest: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/rest.out $(PKG_REST)
	$(call check-coverage,$(COVER_DIR)/rest.out,rest)

.PHONY: coverage-grpc
coverage-grpc: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/grpc.out $$($(GO) list $(PKG_GRPC) | grep -v '/proto/')
	$(call check-coverage,$(COVER_DIR)/grpc.out,grpc)

.PHONY: coverage-server
coverage-server: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/server.out $(PKG_SERVER)
	$(call check-coverage,$(COVER_DIR)/server.out,server)

.PHONY: coverage-cmd
coverage-cmd: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/cmd.out $(PKG_CMD)
	$(call check-coverage,$(COVER_DIR)/cmd.out,cmd)

.PHONY: coverage-protocol
coverage-protocol: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/protocol.out $(PKG_PROTOCOL)
	$(call check-coverage,$(COVER_DIR)/protocol.out,protocol)

.PHONY: coverage-mvcc
coverage-mvcc: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/mvcc.out $(PKG_MVCC)
	$(call check-coverage,$(COVER_DIR)/mvcc.out,mvcc)

.PHONY: coverage-watch
coverage-watch: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/watch.out $(PKG_WATCH)
	$(call check-coverage,$(COVER_DIR)/watch.out,watch)

.PHONY: coverage-consistency
coverage-consistency: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/consistency.out $(PKG_CONSISTENCY)
	$(call check-coverage,$(COVER_DIR)/consistency.out,consistency)

.PHONY: coverage-lease
coverage-lease: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/lease.out $(PKG_LEASE)
	$(call check-coverage,$(COVER_DIR)/lease.out,lease)

.PHONY: coverage-index
coverage-index: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/index.out $(PKG_INDEX)
	$(call check-coverage,$(COVER_DIR)/index.out,index)

.PHONY: coverage-timeseries
coverage-timeseries: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/timeseries.out $(PKG_TIMESERIES)
	$(call check-coverage,$(COVER_DIR)/timeseries.out,timeseries)

.PHONY: coverage-writemode
coverage-writemode: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/writemode.out $(PKG_WRITEMODE)
	$(call check-coverage,$(COVER_DIR)/writemode.out,writemode)

.PHONY: coverage-batch
coverage-batch: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/batch.out $(PKG_BATCH)
	$(call check-coverage,$(COVER_DIR)/batch.out,batch)

.PHONY: coverage-crypto-aesgcm
coverage-crypto-aesgcm: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/crypto-aesgcm.out $(PKG_CRYPTO_AESGCM)
	$(call check-coverage,$(COVER_DIR)/crypto-aesgcm.out,crypto-aesgcm)

.PHONY: coverage-crypto-mem
coverage-crypto-mem: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/crypto-mem.out $(PKG_CRYPTO_MEM)
	$(call check-coverage,$(COVER_DIR)/crypto-mem.out,crypto-mem)

.PHONY: coverage-crypto-shamir
coverage-crypto-shamir: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/crypto-shamir.out $(PKG_CRYPTO_SHAMIR)
	$(call check-coverage,$(COVER_DIR)/crypto-shamir.out,crypto-shamir)

.PHONY: coverage-statemachine
coverage-statemachine: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/statemachine.out $(PKG_STATEMACHINE)
	$(call check-coverage,$(COVER_DIR)/statemachine.out,statemachine)

.PHONY: coverage-seal
coverage-seal: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/seal.out $(PKG_SEAL)
	$(call check-coverage,$(COVER_DIR)/seal.out,seal)

.PHONY: coverage-ceremony
coverage-ceremony: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/ceremony.out $(PKG_CEREMONY)
	$(call check-coverage,$(COVER_DIR)/ceremony.out,ceremony)

.PHONY: coverage-credentials
coverage-credentials: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/credentials.out $(PKG_CREDENTIALS)
	$(call check-coverage,$(COVER_DIR)/credentials.out,credentials)

.PHONY: coverage-tenant
coverage-tenant: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/tenant.out $(PKG_TENANT)
	$(call check-coverage,$(COVER_DIR)/tenant.out,tenant)

.PHONY: coverage-kvstore
coverage-kvstore: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/kvstore.out $(PKG_KVSTORE)
	$(call check-coverage,$(COVER_DIR)/kvstore.out,kvstore)

.PHONY: coverage-storage
coverage-storage: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/storage.out $(PKG_STORAGE)
	$(call check-coverage,$(COVER_DIR)/storage.out,storage)

.PHONY: coverage-storage-file
coverage-storage-file: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/storage-file.out $(PKG_STORAGE_FILE)
	$(call check-coverage,$(COVER_DIR)/storage-file.out,storage-file)

.PHONY: coverage-shard
coverage-shard: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/shard.out $(PKG_SHARD)
	$(call check-coverage,$(COVER_DIR)/shard.out,shard)

.PHONY: coverage-capabilities
coverage-capabilities: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/capabilities.out $(PKG_CAPABILITIES)
	$(call check-coverage,$(COVER_DIR)/capabilities.out,capabilities)

.PHONY: coverage-permission
coverage-permission: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/permission.out $(PKG_PERMISSION)
	$(call check-coverage,$(COVER_DIR)/permission.out,permission)

.PHONY: coverage-role
coverage-role: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/role.out $(PKG_ROLE)
	$(call check-coverage,$(COVER_DIR)/role.out,role)

.PHONY: coverage-auth-rbac
coverage-auth-rbac: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/auth-rbac.out $(PKG_AUTH_RBAC)
	$(call check-coverage,$(COVER_DIR)/auth-rbac.out,auth-rbac)

.PHONY: coverage-auth-middleware
coverage-auth-middleware: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/auth-middleware.out $(PKG_AUTH_MIDDLEWARE)
	$(call check-coverage,$(COVER_DIR)/auth-middleware.out,auth-middleware)

.PHONY: coverage-cert
coverage-cert: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/cert.out $(PKG_CERT)
	$(call check-coverage,$(COVER_DIR)/cert.out,cert)

.PHONY: coverage-cli
coverage-cli: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/cli.out $(PKG_CLI)
	$(call check-coverage,$(COVER_DIR)/cli.out,cli)

.PHONY: coverage-sql-provider
coverage-sql-provider: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-provider.out $(PKG_SQL_PROVIDER)
	$(call check-coverage,$(COVER_DIR)/sql-provider.out,sql-provider)

.PHONY: coverage-sql-engine
coverage-sql-engine: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-engine.out $(PKG_SQL_ENGINE)
	$(call check-coverage,$(COVER_DIR)/sql-engine.out,sql-engine)

.PHONY: coverage-sql-mysql
coverage-sql-mysql: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-mysql.out $(PKG_SQL_MYSQL)
	$(call check-coverage,$(COVER_DIR)/sql-mysql.out,sql-mysql)

.PHONY: coverage-sql-pgsql
coverage-sql-pgsql: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-pgsql.out $(PKG_SQL_PGSQL)
	$(call check-coverage,$(COVER_DIR)/sql-pgsql.out,sql-pgsql)

.PHONY: coverage-sql-query
coverage-sql-query: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-query.out $(PKG_SQL_QUERY)
	$(call check-coverage,$(COVER_DIR)/sql-query.out,sql-query)

.PHONY: coverage-sql-catalog
coverage-sql-catalog: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-catalog.out $(PKG_SQL_CATALOG)
	$(call check-coverage,$(COVER_DIR)/sql-catalog.out,sql-catalog)

.PHONY: coverage-sql-privilege
coverage-sql-privilege: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-privilege.out $(PKG_SQL_PRIVILEGE)
	$(call check-coverage,$(COVER_DIR)/sql-privilege.out,sql-privilege)

.PHONY: coverage-sql-pgcatalog
coverage-sql-pgcatalog: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/sql-pgcatalog.out $(PKG_SQL_PGCATALOG)
	$(call check-coverage,$(COVER_DIR)/sql-pgcatalog.out,sql-pgcatalog)


.PHONY: coverage-etcd
coverage-etcd: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/etcd.out $(PKG_ETCD)
	$(call check-coverage,$(COVER_DIR)/etcd.out,etcd)

.PHONY: coverage-database
coverage-database: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/database.out $(PKG_DATABASE)
	$(call check-coverage,$(COVER_DIR)/database.out,database)

.PHONY: coverage-quic
coverage-quic: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/quic.out $(PKG_QUIC)
	$(call check-coverage,$(COVER_DIR)/quic.out,quic)

.PHONY: coverage-mcp
coverage-mcp: | _cover-dir
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/mcp.out $(PKG_MCP)
	$(call check-coverage,$(COVER_DIR)/mcp.out,mcp)

.PHONY: coverage-sql
coverage-sql: coverage-sql-provider coverage-sql-engine coverage-sql-mysql coverage-sql-pgsql coverage-sql-query coverage-sql-catalog coverage-sql-privilege coverage-sql-pgcatalog

.PHONY: coverage-sdk
coverage-sdk: | _cover-dir
	cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) -coverprofile=../../$(COVER_DIR)/sdk.out ./...
	$(call check-coverage,$(COVER_DIR)/sdk.out,sdk)

# Gates the harness package's coverage on its own.
.PHONY: coverage-testutil-qrdbdharness
coverage-testutil-qrdbdharness: | _cover-dir ## Coverage for the shared qrdbd test harness
	cd $(SDK_DIR) && $(GOTEST) $(TAG_FLAG) -coverprofile=../../$(COVER_DIR)/testutil-qrdbdharness.out $(SDK_PKG_QRDBDHARNESS)
	$(call check-coverage,$(COVER_DIR)/testutil-qrdbdharness.out,testutil-qrdbdharness)

_cover-dir:
	@mkdir -p $(COVER_DIR)

# CI pipeline (runs in the devcontainer)

.PHONY: ci
ci:
	@$(stage-gomodauth) \
	docker compose -f $(COMPOSE_FILE) run --rm --build devcontainer make _ci

.PHONY: _ci
# _ci runs the gates, tests and the full security suite.
_ci: check-tool-versions test-tool-versions test-deps-check check-bundled-gosec test-bundled-gosec test-trivy-db check-compose-targets test-compose-targets test-cluster-cpus test-build-webui test-ci-image test-in-toolchain-image check-action-pins check-no-deprecated-credential-retrieve test-nightly-signal fmt vet vet-sdk vet-tags lint lint-sdk check-publication-bound test-publication-bound check-public-releasable test-public-releasable secure-analyzer test-secure-analyzer security build-server test
	@echo "CI pipeline passed"

# Linting and static analysis

# golangci-lint and go vet use the same build tags as the build.
comma      := ,
space      := $(subst ,, )
LINT_TAGS  := $(subst $(space),$(comma),$(strip $(BUILD_TAGS)))
# The same join applied to the mandatory floor. Used by SUPPORTED_TAG_SETS.
MIN_TAGS   := $(subst $(space),$(comma),$(strip $(REQUIRED_TAGS)))

# Reduced tag rungs, filtered from BUILD_TAGS.
NOMYSQL_TAGS      := $(subst $(space),$(comma),$(strip $(filter-out qrdb_mysql,$(BUILD_TAG_LIST))))
NOPGSQL_TAGS      := $(subst $(space),$(comma),$(strip $(filter-out qrdb_pgsql,$(BUILD_TAG_LIST))))
NOSQLFAMILY_TAGS  := $(subst $(space),$(comma),$(strip $(filter-out qrdb_mysql qrdb_pgsql qrdb_sql,$(BUILD_TAG_LIST))))
NOETCD_TAGS       := $(subst $(space),$(comma),$(strip $(filter-out qrdb_etcd,$(BUILD_TAG_LIST))))

# ACTIONLINT_VERSION comes from scripts/tool-pins.sh.
export ACTIONLINT_VERSION

# WORKFLOW_FILES lists the workflow files that exist.
WORKFLOW_FILES := $(wildcard .github/workflows/*.yml .github/workflows/*.yaml .gitea/workflows/*.yml .gitea/workflows/*.yaml)

# lint-workflows validates workflow syntax, expressions and runner labels.
.PHONY: lint-workflows
lint-workflows:
	@./scripts/require-tool.sh actionlint "$(ACTIONLINT_VERSION)" github.com/rhysd/actionlint/cmd/actionlint
	actionlint -oneline $(WORKFLOW_FILES)

# GO_LINT_PKGS is what lint lints: GO_TEST_PKGS when set, else ./... . Its sdk/go packages are left
# to lint-sdk (./... does not cross the module boundary either).
GO_LINT_PKGS ?= $(or $(GO_TEST_PKGS),./...)
LINT_ROOT_PKGS = $(strip $(filter-out ./$(SDK_DIR) ./$(SDK_DIR)/%,$(GO_LINT_PKGS)))

# LINT_BASE scopes lint to what base..LINT_TIP touched (lane-verify's touched gate, #2540):
# scripts/lint-scope.sh lints the touched packages and their importers under LINT_TAGS, and
# sdk/go whole when it changed or imports one of them. Nothing on a docs-only change; the
# full lint on go.mod, go.sum, go.work, .golangci* or Makefile changes. Unset, lint is unchanged.
LINT_BASE ?=
LINT_TIP  ?=

.PHONY: lint
lint: lint-workflows
	$(if $(LINT_BASE),GO="$(GO)" GOLINT="$(GOLINT)" LINT_TAGS="$(LINT_TAGS)" LINT_FLAGS="--output.text.print-issued-lines=false" ./scripts/lint-scope.sh --lint "$(LINT_BASE)" "$(LINT_TIP)",$(if $(LINT_ROOT_PKGS),$(GOLINT) run --output.text.print-issued-lines=false --build-tags "$(LINT_TAGS)" $(LINT_ROOT_PKGS),$(call go-scope-none,lint)))

# ./... does not cross a module boundary, so sdk/go is linted separately.
.PHONY: lint-sdk
lint-sdk:
	cd $(SDK_DIR) && $(GOLINT) run --config $(CURDIR)/.golangci.yml --build-tags "$(LINT_TAGS)" ./...

.PHONY: vet-sdk
vet-sdk:
	cd $(SDK_DIR) && $(GOVET) $(TAG_FLAG) ./...

# lint-gates is every repository gate CI's lint job runs beside `make lint`.
# check-public-releasable is left out: it needs an untracked pattern file, and release-alpha runs it.
# check-action-pins runs every test of ./test/buildgates under $(GOTEST); check-integration-feature-coverage,
# check-no-deprecated-credential-retrieve, check-no-alias-language and check-lean-standalone each run
# a subset of those tests under the same $(GOTEST), so lint-gates runs them through check-action-pins
# alone and never twice. CI runs lint-gates in the legs LINT_GATES_LEGS, one job each (ci.yml's
# lint-gates matrix), split by measured time: `buildgates` is check-action-pins, `analyzer` the
# secure-analyzer self-test, `gates` the rest.
LINT_GATES_LEGS       := gates buildgates analyzer
LINT_GATES_buildgates := check-action-pins test-it-prebuild-trace
LINT_GATES_analyzer   := test-secure-analyzer
LINT_GATES_gates      := test-require-tool check-bundled-gosec test-bundled-gosec \
	check-tool-versions test-tool-versions check-proto-breaking test-proto-breaking \
	check-licence-headers test-licence-headers test-deps-check test-trivy-db \
	test-cluster-cpus test-build-webui test-ci-image test-in-toolchain-image \
	test-nightly-signal test-coverratchet test-coverage-merge-subprocess \
	check-publication-bound test-publication-bound test-public-releasable \
	check-changelog-fragments test-changelog-fragments test-changelog-assemble \
	test-touched-features test-touched-packages test-lint-scope \
	check-iface-sweep-findings test-iface-sweep-findings check-artifact-paths \
	test-artifact-paths check-generated check-mod-tidy test-mod-tidy test-vet-modules test-test-tags \
	test-release-alpha test-test-cross test-check-release-artifacts test-release-smoke test-repro-compare fmt vet vet-sdk lint-sdk
LINT_GATES  := $(foreach l,$(LINT_GATES_LEGS),$(LINT_GATES_$(l)))
LINT_SWEEPS := vet-tags secure-analyzer

# LINT_GATES_LEG names the one leg `make lint-gates` runs; unset, it runs every gate.
LINT_GATES_LEG ?=
ifneq ($(LINT_GATES_LEG),)
ifneq ($(words $(LINT_GATES_LEG))$(filter-out $(LINT_GATES_LEGS),$(LINT_GATES_LEG)),1)
$(error LINT_GATES_LEG='$(LINT_GATES_LEG)' is not one of the legs: $(LINT_GATES_LEGS))
endif
endif

.PHONY: lint-gates
lint-gates: $(if $(LINT_GATES_LEG),$(LINT_GATES_$(LINT_GATES_LEG)),$(LINT_GATES))

# print-lint-gates-legs prints the legs of lint-gates, the names ci.yml's lint-gates matrix runs.
.PHONY: print-lint-gates-legs
print-lint-gates-legs:
	@printf '%s\n' $(LINT_GATES_LEGS)

# print-lint-gates prints the gates lint-gates runs (of leg LINT_GATES_LEG alone when set), one per line.
.PHONY: print-lint-gates
print-lint-gates:
	@printf '%s\n' $(if $(LINT_GATES_LEG),$(LINT_GATES_$(LINT_GATES_LEG)),$(LINT_GATES))

.PHONY: lint-sweeps
lint-sweeps: $(LINT_SWEEPS)

# Tests for scripts/require-tool.sh.
.PHONY: test-require-tool
test-require-tool:
	@./scripts/require-tool_test.sh
	@./scripts/check-trivy-version_test.sh
	@./scripts/check-trivy-version_test.sh --mutate

# secure-analyzer checks publication-bound files for internal addresses, host names and paths.
.PHONY: secure-analyzer
secure-analyzer:
	@GO="$(GO)" GOLIST="$(GO) list" ./scripts/secure-analyzer.sh --sweep "$(SUPPORTED_TAG_SETS)" "$(GORM_TAGS)"

# The analyzer's self-test against planted violations.
.PHONY: test-secure-analyzer
test-secure-analyzer:
	@GO="$(GO)" ./scripts/secure-analyzer_test.sh

.PHONY: check-publication-bound
check-publication-bound:
	@./scripts/check-publication-bound.sh

# The publication-bound guard's rejecting branches.
.PHONY: test-publication-bound
test-publication-bound:
	@./scripts/check-publication-bound_test.sh

# Tests for scripts/touched-features.sh and scripts/touched-packages.sh.
.PHONY: test-touched-features test-touched-packages
test-touched-features:
	@./scripts/touched-features_test.sh

test-touched-packages:
	@GO="$(GO)" ./scripts/touched-packages_test.sh

# Tests for scripts/lint-scope.sh, the scope of lint LINT_BASE= and vet-tags VET_BASE=.
.PHONY: test-lint-scope
test-lint-scope:
	@GO="$(GO)" ./scripts/lint-scope_test.sh

# check-public-releasable scans the tracked tree for internal addresses, host names and home paths.
.PHONY: check-public-releasable
check-public-releasable:
	@./scripts/check-public-releasable.sh

# Its rejecting and fail-closed branches, against throwaway repositories.
.PHONY: test-public-releasable
test-public-releasable:
	@./scripts/check-public-releasable_test.sh

# Every `uses:` in every workflow resolves to a 40-hex commit.
# The whole package runs for over 30 minutes on a loaded runner. 50m, and the 30m of
# test-it-prebuild-trace after it, fit in the 90 minutes of CI's lint-gates job.
.PHONY: check-action-pins
check-action-pins:
	$(GOTEST) -timeout=50m ./test/buildgates/...

# Gate over the features.mk mapping of docs folders to integration tests.
.PHONY: check-integration-feature-coverage
check-integration-feature-coverage:
	$(GOTEST) -run '^TestIntegrationFeatureCoverage' ./test/buildgates/...

# No Go file declares a []byte credential retrieval method or calls a removed store-level selector.
.PHONY: check-no-deprecated-credential-retrieve
check-no-deprecated-credential-retrieve:
	$(GOTEST) -run '^(TestNoInRepoCallerOfDeprecatedCredentialRetrieve|TestRetrieveSelectors_)' ./test/buildgates/...

# The one gate in the unit suite that reads docs/*.md.
.PHONY: check-no-alias-language
check-no-alias-language:
	$(GOTEST) -run '^TestNoLegacyOrDeprecatedAliasLanguage$$' ./test/buildgates/...

# A lean standalone embedder must not compile features it does not use.
.PHONY: check-lean-standalone
check-lean-standalone:
	$(GOTEST) -run '^TestLeanStandalone' ./test/buildgates/...

# Where the nightly's verdict is reported.
NIGHTLY_SIGNAL_SERVER ?= $(GITHUB_SERVER_URL)
NIGHTLY_SIGNAL_API    ?= $(if $(NIGHTLY_SIGNAL_SERVER),$(NIGHTLY_SIGNAL_SERVER)/api/v1,)
NIGHTLY_SIGNAL_REPO   ?= $(if $(GITHUB_REPOSITORY),$(GITHUB_REPOSITORY),jeremyhahn/go-qrdb)
NIGHTLY_SIGNAL_REF    ?= $(shell git rev-parse --abbrev-ref HEAD 2>/dev/null)
NIGHTLY_SIGNAL_TRIVY  ?= failure

# nightly-signal runs in report mode and files nothing.
.PHONY: nightly-signal
nightly-signal: ## Report what the nightly signal would open, update or close
	$(GO) run ./test/tools/nightlysignal \
		-mode report \
		-repo $(NIGHTLY_SIGNAL_REPO) \
		-api $(NIGHTLY_SIGNAL_API) \
		-ref $(NIGHTLY_SIGNAL_REF) \
		-self signal \
		-job "trivy=Trivy=$(NIGHTLY_SIGNAL_TRIVY)"

# Tests for the nightly signal's decision table, coverage floor and rendering.
.PHONY: test-nightly-signal
test-nightly-signal: ## Test the nightly signal and its workflow coverage floor
	$(GOTEST) ./test/tools/nightlysignal/...

# Every compose target names a real Dockerfile stage, checked by reading the files.
.PHONY: check-compose-targets
check-compose-targets: ## Every compose `target:` names a real Dockerfile stage
	@./scripts/check-compose-targets.sh

# Tests for check-compose-targets' rejecting branches.
.PHONY: test-compose-targets
test-compose-targets: ## Test the compose-target guard
	@./scripts/check-compose-targets_test.sh

# Tests for the cluster stage's CPU cap.
.PHONY: test-cluster-cpus
test-cluster-cpus: ## Test the cluster stage's host-bounded CPU cap
	@./scripts/cluster-cpus_test.sh

# Tests that the default build embeds the web UI and the headless targets stay headless.
.PHONY: test-build-webui
test-build-webui: ## Test make build stays headless and build-server-webui embeds a staged bundle or names the console repo
	@WEBUI_TEST_TAGS="$(WEBUI_BUILD_TAGS)" WEBUI_NONE_TAGS="$(filter-out qrdb_console,$(WEBUI_BUILD_TAGS))" ./scripts/build-webui_test.sh

# Tests for scripts/ci-image.sh against a stub docker.
.PHONY: test-ci-image
test-ci-image: ## Test the CI image hand-off (save, load, GHCR push)
	@./scripts/ci-image_test.sh
	@./scripts/ci-image-history_test.sh

# Tests for scripts/in-toolchain-image.sh.
.PHONY: test-in-toolchain-image
test-in-toolchain-image: ## Test that no stage container outlives its script
	@./scripts/in-toolchain-image_test.sh
	@./scripts/ci-cache-dir_test.sh
	@./scripts/ci-sweep-volumes_test.sh

.PHONY: check-tool-versions
check-tool-versions:
	@./scripts/check-tool-versions.sh

# Tests for check-tool-versions' rejecting branches.
.PHONY: test-tool-versions
test-tool-versions:
	@./scripts/check-tool-versions_test.sh

# A breaking .proto change against PROTO_BREAKING_BASE must raise capabilities.WireVersion (buf, BUF_VERSION).
# It joins LINT_GATES with the lint-gates checkout's fetch-depth: 2; a depth-1 clone has no HEAD^1 (#1778).
PROTO_BREAKING_BASE ?= HEAD^1

.PHONY: check-proto-breaking
check-proto-breaking:
	@./scripts/check-proto-breaking.sh '$(PROTO_BREAKING_BASE)'

# The seeded fixtures are test/buildgates/testdata/protobreaking/{base,additive,break}.
.PHONY: test-proto-breaking
test-proto-breaking:
	@./scripts/check-proto-breaking_test.sh

# A line added against LICENCE_HEADER_BASE must not bring back the Apache header (#3010).
LICENCE_HEADER_BASE ?= HEAD^1

.PHONY: check-licence-headers
check-licence-headers:
	@./scripts/check-licence-headers.sh '$(LICENCE_HEADER_BASE)'

.PHONY: test-licence-headers
test-licence-headers:
	@./scripts/check-licence-headers_test.sh

# The gosec bundled in golangci-lint is read from the binary and compared with GOLANGCI_GOSEC_VERSION.
.PHONY: check-bundled-gosec
check-bundled-gosec: ## The gosec inside golangci-lint is the one the exclusions were measured against
	@./scripts/check-bundled-gosec.sh

# Tests for check-bundled-gosec.
.PHONY: test-bundled-gosec
test-bundled-gosec: ## Test the bundled-gosec guard
	@./scripts/check-bundled-gosec_test.sh
# Symbols no production path can reach, checked against a tracked baseline.
DEADCODE_REFLECT_ROOTS := go-qrdb/cmd/qrdb\.[A-Za-z]*Binding\.[A-Z]
DEADCODE_BASELINE      := test/tools/deadcode/baseline.txt

.PHONY: dead-code
dead-code:
	@go run ./test/tools/deadcode -mod . -name . -tags "$(LINT_TAGS)" \
		-reflect-roots '$(DEADCODE_REFLECT_ROOTS)' -baseline $(DEADCODE_BASELINE)
	@go run ./test/tools/deadcode -mod ./sdk/go -name sdk/go -library -tags "$(LINT_TAGS)" \
		-baseline $(DEADCODE_BASELINE)

# Regenerate the dead-code baseline; the commit must say why each accepted finding is legitimate.
.PHONY: dead-code-baseline
dead-code-baseline:
	@go run ./test/tools/deadcode -mod . -name . -tags "$(LINT_TAGS)" \
		-reflect-roots '$(DEADCODE_REFLECT_ROOTS)' -baseline $(DEADCODE_BASELINE) -write-baseline
	@go run ./test/tools/deadcode -mod ./sdk/go -name sdk/go -library -tags "$(LINT_TAGS)" \
		-baseline $(DEADCODE_BASELINE) -write-baseline

# Interface-method call sweep
IFACESWEEP_DIR := test/tools/ifacesweep/findings

.PHONY: iface-sweep
iface-sweep:
	@mkdir -p $(IFACESWEEP_DIR)
	@go run ./test/tools/ifacesweep -tags "$(MIN_TAGS)" -out $(IFACESWEEP_DIR)/min-tags.tsv
	@go run ./test/tools/ifacesweep -tags "$(LINT_TAGS)" -out $(IFACESWEEP_DIR)/full-tags.tsv

# The committed findings must contain only repo-relative paths.
.PHONY: check-iface-sweep-findings
check-iface-sweep-findings:
	@./scripts/check-iface-sweep-findings.sh

# Tests for check-iface-sweep-findings.
.PHONY: test-iface-sweep-findings
test-iface-sweep-findings:
	@./scripts/check-iface-sweep-findings_test.sh

# Committed generated artifacts must contain no absolute paths; add new artifacts to scripts/check-artifact-paths.sh.
.PHONY: check-artifact-paths
check-artifact-paths:
	@./scripts/check-artifact-paths.sh

# Tests for check-artifact-paths.
.PHONY: test-artifact-paths
test-artifact-paths:
	@./scripts/check-artifact-paths_test.sh

# Generated sources must match internal/scopegen's output.
.PHONY: check-generated
check-generated:
	cd sdk/go && GOWORK=off $(GO) run ./transport/embedded/internal/scopegen -check transport/embedded/database_scope_services.go -forward-check transport/embedded/replica_forward_methods.go

# check-plugin-lock compares the go.mod and go.sum of the distribution in PLUGIN_DIST with its plugins.lock
# (docs/plugin-lock/README.md). go-qrdb has no plugins; its tests check the reference distribution of test/plugin.
PLUGIN_DIST ?=
.PHONY: check-plugin-lock
check-plugin-lock:
	@[ -n '$(PLUGIN_DIST)' ] || { echo "ERROR: set PLUGIN_DIST to the distribution's directory" >&2; exit 1; }
	cd $(SDK_DIR) && GOWORK=off $(GO) run ./plugin/lock/cmd/pluginlock check -dir '$(abspath $(PLUGIN_DIST))'

.PHONY: vet
vet:
	$(GOVET) $(TAG_FLAG) ./...

# Supported build-tag combinations
SUPPORTED_TAG_SETS := $(MIN_TAGS) $(MIN_TAGS),integration $(MIN_TAGS),clusterproof $(MIN_TAGS),clusterproof,clusterproof_container $(MIN_TAGS),etcdconformance $(MIN_TAGS),etcdconformance,etcdconformance_cluster $(LINT_TAGS) $(LINT_TAGS),integration $(LINT_TAGS),qrdb_fts $(NOMYSQL_TAGS) $(NOMYSQL_TAGS),integration $(NOPGSQL_TAGS) $(NOPGSQL_TAGS),integration $(NOSQLFAMILY_TAGS) $(NOSQLFAMILY_TAGS),integration $(NOETCD_TAGS) $(NOETCD_TAGS),integration

# TEST_TAGS_SETS is the subset of SUPPORTED_TAG_SETS that `make test-tags` runs.
# CI runs it in the legs TEST_TAGS_LEGS, one job each (ci.yml's test-tags
# matrix), split by measured time (minutes per set in a merge queue run; each
# leg's first set also compiles, about 3): leg 1 the full set (5 over every
# TEST_TAGS_PKGS package; now over TEST_TAGS_FULL_PKGS alone) and etcd off
# (2.4), leg 3 MySQL off (2.8) and ci.yml's test-objstore-cloud step (3.4).
# #2420: the old leg 2 (PostgreSQL off, the SQL family off, the codec_cbor and
# the upgrade-probe runs) took 13.5-16.0 minutes, pkg/service 216, 127, 125 and
# 109 s of it in the four runs (merge_group run 49353923830), so it is three
# legs: leg 2 PostgreSQL off, leg 4 the SQL family off, and leg 5 no tag set
# but the codec_cbor and upgrade-probe runs. Every set, and each of those two
# runs, is in exactly one leg (print-test-tags-parts), so the legs together
# run what `make test-tags` runs unsplit.
TEST_TAGS_LEGS   := 1 2 3 4 5
TEST_TAGS_SETS_1 := $(LINT_TAGS) $(NOETCD_TAGS)
TEST_TAGS_SETS_2 := $(NOPGSQL_TAGS)
TEST_TAGS_SETS_3 := $(NOMYSQL_TAGS)
TEST_TAGS_SETS_4 := $(NOSQLFAMILY_TAGS)
TEST_TAGS_SETS_5 :=
TEST_TAGS_SETS   := $(foreach l,$(TEST_TAGS_LEGS),$(TEST_TAGS_SETS_$(l)))
# TEST_TAGS_LEG names the one leg `make test-tags` runs; unset, it runs every leg.
TEST_TAGS_LEG ?=
# TEST_TAGS_LEG_SETS is the sets test-tags runs: leg TEST_TAGS_LEG's, or every set.
TEST_TAGS_LEG_SETS = $(strip $(if $(TEST_TAGS_LEG),$(TEST_TAGS_SETS_$(TEST_TAGS_LEG)),$(TEST_TAGS_SETS)))
# TEST_TAGS_CBOR_LEG is the leg that runs the codec_cbor packages,
# TEST_TAGS_PROBE_LEG the leg that runs test-upgrade-probe.
TEST_TAGS_CBOR_LEG  := 5
TEST_TAGS_PROBE_LEG := 5

# TEST_TAGS_PKGS is the command surface `make test-tags` runs, plus pkg/service.
TEST_TAGS_PKGS := ./cmd/qrdbd/... ./cmd/qrdb/... ./pkg/service

# TEST_TAGS_FULL_SET, the full rung, is the tag set the coverage legs
# TEST_TAGS_FULL_LEGS already run with -race and no -run or -skip filter
# (coverage-leg's TAG_FLAG is BUILD_TAGS, LINT_TAGS joined by commas), so
# test-tags runs it only over TEST_TAGS_FULL_PKGS: the TEST_TAGS_PKGS packages
# those legs do not run. ./cmd/qrdbd is one, coverage-merge-subprocess.sh
# --list takes it out of the auth leg. test/buildgates' TestTestTagsFullRung
# fails if a package left out of TEST_TAGS_FULL_PKGS is not in those legs.
#
# The narrowing is off unless TEST_TAGS_NARROW=1, which ci.yml may set only on
# an event where the coverage legs run in full (`make coverage-leg`, never
# the scoped `make test` of a pull request's affected packages), so a run
# that drops a package from the full rung always has a run that tests it under
# that rung. The full rung is picked by position, TEST_TAGS_FULL_AT in
# TEST_TAGS_SETS and in leg TEST_TAGS_FULL_LEG's sets, not by its tag string:
# a reduced rung equal to it (etcd off under WITH_QRDB_ETCD=0) runs every
# TEST_TAGS_PKGS package.
TEST_TAGS_FULL_SET  := $(LINT_TAGS)
TEST_TAGS_FULL_PKGS := ./cmd/qrdbd/...
TEST_TAGS_FULL_LEGS := auth service
TEST_TAGS_FULL_LEG  := 1
TEST_TAGS_FULL_AT   := 1
TEST_TAGS_NARROW    ?=
# TEST_TAGS_NARROW_ARGS is test-tags.sh's NARROW_AT and NARROW_PACKAGES, or
# nothing when narrowing is off or leg TEST_TAGS_LEG has no full rung.
TEST_TAGS_NARROW_ARGS = $(if $(filter 1,$(TEST_TAGS_NARROW)),$(if $(filter-out $(TEST_TAGS_FULL_LEG),$(TEST_TAGS_LEG)),,"$(TEST_TAGS_FULL_AT)" "$(TEST_TAGS_FULL_PKGS)"))

# The CBOR codec compiles only under codec_cbor, so test-tags runs its packages once more with it.
CODEC_CBOR_TAGS := $(LINT_TAGS),codec_cbor
CODEC_CBOR_TEST_PKGS := ./pkg/dao ./pkg/service

# vet-tags vets every Go module in the tree under each of its tag sets.
# VET_BASE scopes it to what base..VET_TIP touched (lane-verify's touched gate, #2540): the
# packages scripts/lint-scope.sh selects, under every SUPPORTED_TAG_SETS set (GORM_TAGS for
# the gorm conformance module). Unset, vet-tags is unchanged.
VET_BASE ?=
VET_TIP  ?=

.PHONY: vet-tags
vet-tags:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	$(if $(VET_BASE),GO="$(GO)" GOVET="$(GOVET)" GOLIST="$(GO) list" TAG_SETS="$(SUPPORTED_TAG_SETS)" GORM_TAGS="$(GORM_TAGS)" ./scripts/lint-scope.sh --vet "$(VET_BASE)" "$(VET_TIP)",GOVET="$(GOVET)" GOLIST="$(GO) list" ./scripts/vet-modules.sh --vet "$(SUPPORTED_TAG_SETS)" "$(GORM_TAGS)")

# test-tags runs the daemon and CLI tests under every rung in TEST_TAGS_SETS,
# or under the rungs of leg TEST_TAGS_LEG alone.
.PHONY: test-tags
test-tags:
	@$(if $(TEST_TAGS_LEG),$(if $(filter-out $(TEST_TAGS_LEGS),$(TEST_TAGS_LEG))$(word 2,$(TEST_TAGS_LEG)),echo "test-tags: TEST_TAGS_LEG='$(TEST_TAGS_LEG)' is not one of the legs: $(TEST_TAGS_LEGS)" >&2; exit 2,:),:)
	$(if $(TEST_TAGS_LEG_SETS),GOTEST="$(GO) test" GOLIST="$(GO) list" ./scripts/test-tags.sh "$(TEST_TAGS_LEG_SETS)" "$(TEST_TAGS_PKGS)" $(TEST_TAGS_NARROW_ARGS),@echo "test-tags: leg $(TEST_TAGS_LEG) runs no tag set: its sets are in the other legs")
	$(if $(filter-out $(TEST_TAGS_CBOR_LEG),$(TEST_TAGS_LEG)),@echo "test-tags: leg $(TEST_TAGS_LEG): the codec_cbor run is in leg $(TEST_TAGS_CBOR_LEG)",$(GO) test -count=1 -tags=$(CODEC_CBOR_TAGS) $(CODEC_CBOR_TEST_PKGS))
	$(if $(filter-out $(TEST_TAGS_PROBE_LEG),$(TEST_TAGS_LEG)),@echo "test-tags: leg $(TEST_TAGS_LEG): the upgrade-probe run is in leg $(TEST_TAGS_PROBE_LEG)",$(MAKE) --no-print-directory test-upgrade-probe)

# print-test-tags-legs prints the legs of test-tags, the names ci.yml's test-tags matrix runs.
.PHONY: print-test-tags-legs
print-test-tags-legs:
	@printf '%s\n' $(TEST_TAGS_LEGS)

# print-test-tags-parts prints, one per line, what test-tags runs (leg TEST_TAGS_LEG's share when
# set): its tag sets, then codec_cbor and upgrade-probe for the codec_cbor and upgrade-probe runs.
.PHONY: print-test-tags-parts
print-test-tags-parts:
	@printf '%s\n' $(TEST_TAGS_LEG_SETS) \
		$(if $(filter-out $(TEST_TAGS_CBOR_LEG),$(TEST_TAGS_LEG)),,codec_cbor) \
		$(if $(filter-out $(TEST_TAGS_PROBE_LEG),$(TEST_TAGS_LEG)),,upgrade-probe)

# print-test-tags-full prints, one per line, the full rung's tag set, then
# the packages test-tags runs under it, the coverage legs that run the rest of
# TEST_TAGS_PKGS under it, and TEST_TAGS_PKGS, each line a key and its words.
.PHONY: print-test-tags-full
print-test-tags-full:
	@printf 'set %s\n' "$(TEST_TAGS_FULL_SET)"
	@printf 'pkgs %s\n' "$(TEST_TAGS_FULL_PKGS)"
	@printf 'legs %s\n' "$(TEST_TAGS_FULL_LEGS)"
	@printf 'all %s\n' "$(TEST_TAGS_PKGS)"
	@printf 'at %s\n' "$(TEST_TAGS_FULL_AT)"
	@printf 'leg %s\n' "$(TEST_TAGS_FULL_LEG)"

# test-test-tags runs the tests of scripts/test-tags.sh.
.PHONY: test-test-tags
test-test-tags:
	@./scripts/test-tags_test.sh

# print-test-tags-sets prints the sets test-tags runs (of leg TEST_TAGS_LEG alone when set), one per line.
.PHONY: print-test-tags-sets
print-test-tags-sets:
	@printf '%s\n' $(if $(TEST_TAGS_LEG),$(TEST_TAGS_SETS_$(TEST_TAGS_LEG)),$(TEST_TAGS_SETS))

# print-tag-sets prints the declared combinations, one per line.
.PHONY: print-tag-sets
print-tag-sets:
	@printf '%s\n' $(SUPPORTED_TAG_SETS)

# print-build-tags prints BUILD_TAGS, the tag set coverage is measured under.
.PHONY: print-build-tags
print-build-tags:
	@printf '%s\n' "$(strip $(BUILD_TAGS))"

# print-trivy-version prints TRIVY_VERSION for the CI trivy job.
.PHONY: print-trivy-version
print-trivy-version:
	@printf '%s\n' $(TRIVY_VERSION)

# Tests for scripts/vet-modules.sh.
.PHONY: test-vet-modules
test-vet-modules:
	@./scripts/vet-modules_test.sh

# fmt-check is the name the factory's verify gate runs; it is fmt.
.PHONY: fmt-check
fmt-check: fmt

.PHONY: fmt
fmt:
	@UNFORMATTED=$$($(GOFMT) -l .); \
	if [ -n "$${UNFORMATTED}" ]; then \
		echo "Files not formatted:"; \
		echo "$${UNFORMATTED}"; \
		exit 1; \
	fi; \
	echo "All files formatted correctly"

# fmt-check is the name the factory's verify gate runs; it is the same check.
.PHONY: fmt-check
fmt-check: fmt

# Release hygiene

# The nested modules are tagged in lockstep with the root module.
.PHONY: check-tag-lockstep
check-tag-lockstep:
	@./scripts/check-tag-lockstep.sh


.PHONY: test-tag-lockstep
test-tag-lockstep:
	@./scripts/check-tag-lockstep_test.sh

# release-alpha refuses a nested module whose root require is not the release.
.PHONY: test-root-require-version
test-root-require-version:
	@./scripts/check-root-require-version_test.sh

# VERSION, the newest CHANGELOG release heading and the git tag must agree.
RELEASE_TAG :=

.PHONY: check-version-reconciled
check-version-reconciled: override export REL_RELEASE_TAG := $(value RELEASE_TAG)
check-version-reconciled:
	@num='(0|[1-9][0-9]*)'; \
	if [ -n "$$REL_RELEASE_TAG" ] && \
	   ! printf '%s' "$$REL_RELEASE_TAG" | grep -Eq "^([A-Za-z0-9][A-Za-z0-9._-]*/)*v$${num}\.$${num}\.$${num}(-(alpha|beta|rc))?$$"; then \
	  echo "ERROR: RELEASE_TAG is not a release tag: $$REL_RELEASE_TAG"; \
	  echo "  expected [<module-path>/]vX.Y.Z with an optional -alpha/-beta/-rc"; \
	  echo "  (release-versioning.md 1). A tag that cannot name a release is not"; \
	  echo "  one this check should reason about, and git accepts far more in a"; \
	  echo "  tag name than a shell treats as inert."; \
	  exit 1; \
	fi; \
	./scripts/check-version-reconciled.sh . "$$REL_RELEASE_TAG"

.PHONY: test-version-reconciled
test-version-reconciled:
	@./scripts/check-version-reconciled_test.sh

# Changelog fragments (changelog.d/README.md): every fragment is well formed,
# and BASE...HEAD adds no line to CHANGELOG.md's [Unreleased]. BASE defaults
# to HEAD^1, the parent the lint-gates checkout (fetch-depth: 2) holds: on a
# pull_request run that is the merge commit's first parent (the PR's base), on
# a merge_group or push run the commit before the entry, so BASE...HEAD is the
# change under test. `:=` keeps an environment BASE out; `BASE=<ref>` on the
# command line checks another range and `BASE=` skips the [Unreleased] check.
BASE := HEAD^1

.PHONY: check-changelog-fragments
check-changelog-fragments: override export CL_BASE := $(value BASE)
check-changelog-fragments:
	@./scripts/check-changelog-fragments.sh . "$$CL_BASE"

.PHONY: test-changelog-fragments
test-changelog-fragments:
	@./scripts/check-changelog-fragments_test.sh

# The release cut (docs/release/user.md, "Cutting a release" step 1): moves the
# changelog.d fragments and the [Unreleased] entries into a new
# `## [VERSION] - <UTC date>` section, writes VERSION, deletes the fragments
# and runs check-version-reconciled. Commit the result as the bump that
# release-alpha tags; this target never commits, tags or pushes.
.PHONY: changelog-assemble
changelog-assemble: override export CL_VERSION := $(value VERSION)
changelog-assemble:
	@test -n "$$CL_VERSION" || { echo 'ERROR: state the version explicitly: make changelog-assemble VERSION=X.Y.Z-alpha'; exit 1; }
	@./scripts/changelog-assemble.sh . "$$CL_VERSION"

.PHONY: test-changelog-assemble
test-changelog-assemble:
	@./scripts/changelog-assemble_test.sh

# The UI coverage matrix's row counts, computed from its Operations table; the
# matrix stores none, and a stored `Rows: <n>` line fails this target.

# Tests for release-alpha; a published tag is immutable.
.PHONY: test-release-alpha
test-release-alpha:
	@./scripts/check-release-alpha_test.sh

# Security scanning

# Every scanner in `security` fails when its binary is absent.
define require-scanner
	@command -v $(1) >/dev/null 2>&1 || { \
		echo "ERROR: $(1) is not installed, and this suite does not skip scanners." >&2; \
		echo "  A scanner that did not run is not a scanner that passed (#299)." >&2; \
		echo "  Install: $(2)" >&2; \
		exit 1; \
	}
endef

# Install hints use the pinned versions from scripts/tool-pins.sh, never @latest.

# GOLANGCI_GOSEC_VERSION is the gosec bundled in golangci-lint, checked by check-bundled-gosec.
GOLANGCI_GOSEC_VERSION := v2.29.0

export GOLANGCI_LINT_VERSION
export GOSEC_VERSION
export XTOOLS_VERSION
export XNET_VERSION
export GOVULNCHECK_VERSION
export BUF_VERSION
export TRIVY_VERSION
export TRIVY_IMAGE
# The compose dev services need GO_IMAGE for the Dockerfile's global FROMs.
export GO_IMAGE

# Direct docker builds pass the scanner pins explicitly.
SCANNER_BUILD_ARGS := \
  --build-arg GO_IMAGE=$(GO_IMAGE) \
  --build-arg GOLANGCI_LINT_VERSION=$(GOLANGCI_LINT_VERSION) \
  --build-arg GOSEC_VERSION=$(GOSEC_VERSION) \
  --build-arg XTOOLS_VERSION=$(XTOOLS_VERSION) \
  --build-arg XNET_VERSION=$(XNET_VERSION) \
  --build-arg GOVULNCHECK_VERSION=$(GOVULNCHECK_VERSION) \
  --build-arg BUF_VERSION=$(BUF_VERSION) \
  --build-arg TRIVY_VERSION=$(TRIVY_VERSION)

# gosec's install hint builds it as the images do: in a throwaway module with the
# pinned x/tools and x/net, its version stamped by -ldflags.
GOSEC_INSTALL       := rm -rf /tmp/gosec-build && mkdir /tmp/gosec-build && cd /tmp/gosec-build && go mod init gosec-build && go get github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION) golang.org/x/tools@$(XTOOLS_VERSION) golang.org/x/net@$(XNET_VERSION) && go install -ldflags '-X main.Version=$(GOSEC_VERSION)' github.com/securego/gosec/v2/cmd/gosec && cd / && rm -rf /tmp/gosec-build
GOVULNCHECK_INSTALL := go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
# trivy's install hint builds it as the images do (#2556): from source in a throwaway
# module with the pinned x/net, its version stamped by -ldflags.
TRIVY_INSTALL       := rm -rf /tmp/trivy-build && mkdir /tmp/trivy-build && cd /tmp/trivy-build && go mod init trivy-build && go get github.com/aquasecurity/trivy/cmd/trivy@$(TRIVY_VERSION) golang.org/x/net@$(XNET_VERSION) && go install -ldflags '-s -w -X github.com/aquasecurity/trivy/pkg/version/app.ver=$(patsubst v%,%,$(TRIVY_VERSION))' github.com/aquasecurity/trivy/cmd/trivy && cd / && rm -rf /tmp/trivy-build

# gosec scans with LINT_TAGS, comma-joined, over the root module; gosec-sdk scans sdk/go.
GOSEC_FLAGS := -concurrency 4 -tests -exclude-generated -tags "$(LINT_TAGS)" -exclude=$(GOSEC_EXCLUDE) -exclude-rules='_test\.go$$:G104' -severity=low -confidence=medium
.PHONY: gosec
gosec:
	$(call require-scanner,$(GOSEC),$(GOSEC_INSTALL))
	$(GOSEC) $(GOSEC_FLAGS) $(GOSEC_EXCLUDE_DIRS) ./...

# The SDK module, scanned with the same exclusions.
.PHONY: gosec-sdk
gosec-sdk:
	$(call require-scanner,$(GOSEC),$(GOSEC_INSTALL))
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	cd $(SDK_DIR) && $(GOSEC) $(GOSEC_FLAGS) -exclude-dir=testdata ./...

# SARIF for GitHub code scanning.
.PHONY: gosec-sarif
gosec-sarif:
	$(GOSEC) $(GOSEC_FLAGS) -fmt=sarif -out=gosec.sarif $(GOSEC_EXCLUDE_DIRS) ./... || true

# govulncheck is blocking.
.PHONY: vuln
vuln:
	$(call require-scanner,$(GOVULNCHECK),$(GOVULNCHECK_INSTALL))
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	$(GOVULNCHECK) ./... && cd sdk/go && $(GOVULNCHECK) ./...

# vulncheck is an alias of vuln.
.PHONY: vulncheck
vulncheck: vuln

# Runs the Go toolchain, so no require-scanner guard.
.PHONY: mod-verify
mod-verify:
	$(GO) mod verify
	cd sdk/go && $(GO) mod verify

# Every tracked module's go.mod and go.sum match its sources.
.PHONY: check-mod-tidy
check-mod-tidy:
	@GO="$(GO)" ./scripts/check-mod-tidy.sh

.PHONY: test-mod-tidy
test-mod-tidy:
	@GO="$(GO)" ./scripts/check-mod-tidy_test.sh

# Directories excluded from the filesystem scan.
TRIVY_SKIP_DIRS := --skip-dirs test,cmd/qrdbd/data

# The oldest vulnerability database this leg certifies a tree with.
TRIVY_DB_MAX_AGE_HOURS := 24

# Download the vulnerability database, check its age, then scan with --skip-db-update.
define trivy-certified-db
	@./scripts/trivy-certified-db.sh $(TRIVY_DB_MAX_AGE_HOURS)
endef

# The blocking severity floor.
TRIVY_GATE_SEVERITY := CRITICAL,HIGH

# The scan includes dev dependencies.
TRIVY_SCOPE := --include-dev-deps

.PHONY: trivy
trivy:
	$(call require-scanner,trivy,$(TRIVY_INSTALL))
	$(trivy-certified-db)
	trivy fs --scanners vuln,secret $(TRIVY_SCOPE) --severity $(TRIVY_GATE_SEVERITY) --exit-code 1 --skip-db-update $(TRIVY_SKIP_DIRS) .

# The reporting floor
TRIVY_REPORT_SEVERITY := MEDIUM,LOW

.PHONY: trivy-report
trivy-report: ## Report sub-threshold (MEDIUM/LOW) advisories; advisory in nightly, blocks no merge
	$(call require-scanner,trivy,$(TRIVY_INSTALL))
	$(trivy-certified-db)
	trivy fs --scanners vuln,secret $(TRIVY_SCOPE) --severity $(TRIVY_REPORT_SEVERITY) --exit-code 1 --skip-db-update $(TRIVY_SKIP_DIRS) .
	@echo "== UNKNOWN band (advisory; no score assigned, often no fix available) =="
	trivy fs --scanners vuln $(TRIVY_SCOPE) --severity UNKNOWN --exit-code 0 --skip-db-update $(TRIVY_SKIP_DIRS) .

# Tests for the trivy database age check.
.PHONY: test-trivy-db
test-trivy-db: ## Test the trivy database-age guard
	@./scripts/check-trivy-db_test.sh
	@./scripts/trivy-certified-db_test.sh

# The security suite CI runs: gosec, govulncheck, go mod verify and trivy fs.
.PHONY: security
security: gosec gosec-sdk vuln mod-verify trivy
	@echo "Security suite passed: $^"

# Every direct requirement is at its latest release unless its go.mod line says why it is held.
.PHONY: deps-check
# deps-check and deps-bump use the shared depscheck tool.
DEPS_CHECK_MODULES ?= . sdk/go sdk/go/gorm/conformance test/clusterproof test/etcdconformance test/etcdconformance/storage test/performance/cmd/kvcompare test/performance/etcd-benchmark test/performance/qrdb test/performance/tikv test/vanguardprobe
DEPS_CHECK_VULN_TAGS ?= gormconformance,clusterproof,etcdconformance,benchmark

deps-check:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	$(GO) run ./scripts/depscheck -go $(GO) $(if $(DEPS_CHECK_BASE),-base $(DEPS_CHECK_BASE)) -vuln -govulncheck $(GOVULNCHECK) $(if $(DEPS_CHECK_VULN_TAGS),-vuln-tags $(DEPS_CHECK_VULN_TAGS)) $(DEPS_CHECK_MODULES)

# Every resolved Go and npm dependency's licence is on docs/licence-allowlist, or is an exception
# the owner approved there. LICENCE_RELEASED holds the modules whose packages ship: a build-test
# exception does not cover a dependency they import under a tag set in LICENCE_TAGS.
LICENCE_RELEASED ?= . sdk/go sdk/go/gorm/conformance
LICENCE_TAGS     ?= $(subst $(space),$(comma),$(RELEASE_TAGS)) gormconformance
LICENCE_NPM      ?= sdk/typescript/package-lock.json
.PHONY: licence-check
licence-check:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	$(GO) run ./scripts/sbom $(LICENCE_RELEASED:%=-released %) $(LICENCE_TAGS:%=-tags %) $(LICENCE_NPM:%=-npm %) $(DEPS_CHECK_MODULES)

.PHONY: deps-bump
deps-bump:
	@$(stage-gomodauth) \
	eval "$${GOMODAUTH:-}"; \
	$(GO) run ./scripts/depscheck -go $(GO) -bump $(DEPS_CHECK_MODULES)

.PHONY: test-deps-check
test-deps-check:
	$(GO) test -count=1 ./scripts/depscheck

# Docker

# docker-build-release builds the release image with the module-credential prelude.
# RELEASE_IMAGE names it; RELEASE_IMAGE_TAGS, when set, replaces the Dockerfile's BUILD_TAGS.
RELEASE_IMAGE ?= qrdbd:$(BUILD_VERSION)
RELEASE_IMAGE_TAGS ?=
.PHONY: docker-build-release
docker-build-release:
	@$(stage-gomodauth) \
	DOCKER_BUILDKIT=1 docker buildx build --load \
	  --secret id=gomodauth,env=GOMODAUTH \
	  $(DEVCACHE_APT_SECRET) \
	  --build-arg BUILD_VERSION=$(BUILD_VERSION) \
	  $(if $(RELEASE_IMAGE_TAGS),--build-arg BUILD_TAGS="$(RELEASE_IMAGE_TAGS)") \
	  -t $(RELEASE_IMAGE) .

.PHONY: docker-run-release
docker-run-release:
	docker run --rm -p 63001:63001 -p 63002:63002 -p 63003:63003 qrdbd:$(BUILD_VERSION)

.PHONY: docker-run-devcontainer
docker-run-devcontainer:
	@$(stage-gomodauth) \
	docker compose -f $(COMPOSE_FILE) run --rm --build devcontainer

# The CI image
DEVCONTAINER_DIR     := build/docker/devcontainer
DEVCONTAINER_COMPOSE := $(DEVCONTAINER_DIR)/compose.yaml
DEVCONTAINER_MODULES := . sdk/go sdk/go/gorm/conformance test/clusterproof test/etcdconformance test/etcdconformance/storage \
	test/performance/cmd/kvcompare test/performance/etcd-benchmark \
	test/performance/qrdb test/performance/tikv test/vanguardprobe \
	test/integration/testdata/released
TOOLCHAIN_TAG   = $(shell cat $(DEVCONTAINER_DIR)/Dockerfile $(TOOL_PINS) $(foreach m,$(DEVCONTAINER_MODULES),$(m)/go.mod $(m)/go.sum) | sha256sum | cut -c1-16)
TOOLCHAIN_IMAGE = qrdb-toolchain:$(TOOLCHAIN_TAG)

# The integration image and its compose project; the tag is a hash of the build inputs.
APK_INDEX_SUM ?=

# apk-index-sum prints the APK index checksum the CI jobs read.
.PHONY: apk-index-sum
apk-index-sum:
	@APK_BASE_IMAGES='$(GO_IMAGE)' scripts/apk-index-sum.sh
IT_TAG     = $(shell if git rev-parse -q --verify 'HEAD^{tree}' >/dev/null 2>&1; then \
	{ echo 'GO_IMAGE=$(GO_IMAGE)'; echo 'IT_TAGS=$(IT_TAGS)'; echo 'IT_HARNESS_TAGS=$(IT_HARNESS_TAGS)'; echo 'APK_INDEX_SUM=$(APK_INDEX_SUM)'; git rev-parse 'HEAD^{tree}'; git diff --no-ext-diff --binary HEAD; \
	  git ls-files -z -o --exclude-standard | xargs -0r sha256sum --; } | sha256sum | cut -c1-16; \
	else echo $(DOCKER_TAG); fi)
IT_IMAGE   ?= qrdb-ci-it:$(IT_TAG)
IT_PROJECT ?= qrdb-it-$(DOCKER_TAG)

# CI loads the prebuilt integration image (IT_PREBUILT=1) and never rebuilds it in a leg.
IT_PREBUILT ?=
# The lookup runs under the teardown bound (#2149): a daemon that stops
# answering fails the stage in INT_TEARDOWN_TIMEOUT seconds, not at the job limit.
it-require-prebuilt = timeout -k 5 $(INT_TEARDOWN_TIMEOUT) docker image inspect '$(IT_IMAGE)' >/dev/null 2>&1; it_rc=$$?; if [ $$it_rc -eq 124 ] || [ $$it_rc -eq 137 ]; then echo "ERROR: docker image inspect $(IT_IMAGE) timed out after $(INT_TEARDOWN_TIMEOUT)s: the docker daemon is not answering" >&2; exit 1; elif [ $$it_rc -ne 0 ]; then echo "ERROR: $(IT_IMAGE) is not on this daemon: a prebuilt image is loaded from docker-build's artifact (scripts/ci-image.sh load), never built" >&2; exit 1; fi
# it-image-step is integration-test's image step.
it-image-step = $(if $(filter 1,$(IT_PREBUILT))$(findstring @sha256:,$(IT_IMAGE))$(filter sha256:%,$(IT_IMAGE)),$(it-require-prebuilt),$(MAKE) -s -C $(CURDIR) docker-build-it || exit $$?)

# The dev caches (#2061): every Dockerfile that runs apt-get mounts the
# devcache_apt BuildKit secret in that RUN and uses the address when
# reachable; the devcontainer's dev stage reads devcache_npm the same way. A
# secret, never a build argument: no layer and no history entry keeps it
# (scripts/ci-image-history.sh fails an image that does). Unset, no secret
# and the same image from the public mirrors.
DEVCACHE_APT_SECRET = $(if $(DEVCACHE_APT_PROXY),--secret id=devcache_apt$(DEVCACHE_COMMA)env=DEVCACHE_APT_PROXY)
DEVCACHE_SECRETS = $(DEVCACHE_APT_SECRET) $(if $(DEVCACHE_NPM_REGISTRY),--secret id=devcache_npm$(DEVCACHE_COMMA)env=DEVCACHE_NPM_REGISTRY)
DEVCACHE_COMMA := ,
# The Go build proxy (DS-11899) the same way: the devcontainer's module and
# tool downloads mount the goproxy secret and set GOPROXY for that RUN only,
# so neither the history nor the image config records the address. Its value
# is GO_BUILD_PROXY when set, else GOPROXY when set; with neither, no secret
# and the RUNs use https://proxy.golang.org.
GOPROXY_SECRET = $(if $(GO_BUILD_PROXY),--secret id=goproxy$(DEVCACHE_COMMA)env=GO_BUILD_PROXY,$(if $(GOPROXY),--secret id=goproxy$(DEVCACHE_COMMA)env=GOPROXY))

REQUIRE_BUILDX = @docker buildx version >/dev/null 2>&1 || { echo "docker buildx is required (the Dockerfile mounts the gomodauth BuildKit secret)" >&2; exit 1; }

# Image builds pass the module credentials as a BuildKit secret.
# DS-11366 (#1918): every image build is `docker buildx build --load`, so it
# follows BUILDX_BUILDER and still lands in the daemon. A self-hosted CI job
# sets BUILDX_BUILDER=qrdb-ci, a docker-container builder whose containers run
# under ci.slice; that driver keeps a result in its cache alone unless --load
# is given. With BUILDX_BUILDER unset, the daemon's default builder builds.
# `docker compose` builds follow BUILDX_BUILDER as well and always load.
#
# BASE_CACHE_REF names the ghcr.io BuildKit cache of the tree-independent
# stages, modules and base (scripts/ci-base-cache.sh), and BASE_CACHE_CONFIG the
# docker config that reads it: CI's docker-build sets both, so a build takes
# those stages' layers from main's cache when it holds this base-cache-hash; a
# miss builds them. Unset (any local build), no cache is read.
DEVCONTAINER_BUILD = $(if $(BASE_CACHE_CONFIG),DOCKER_CONFIG='$(BASE_CACHE_CONFIG)') \
	DOCKER_BUILDKIT=1 docker buildx build --load $(DEVCONTAINER_BUILD_FLAGS) \
	$(if $(BASE_CACHE_REF),--cache-from 'type=registry$(DEVCACHE_COMMA)ref=$(BASE_CACHE_REF)')
DEVCONTAINER_BUILD_FLAGS = \
	--secret id=gomodauth,env=GOMODAUTH \
	--build-arg GO_IMAGE=$(GO_IMAGE) \
	--build-arg IT_TAGS="$(IT_TAGS)" \
	--build-arg IT_HARNESS_TAGS="$(IT_HARNESS_TAGS)" \
	$(DEVCACHE_SECRETS) \
	$(GOPROXY_SECRET) \
	-f $(DEVCONTAINER_DIR)/Dockerfile

# IT_TAGS is the tag set the integration suites compile under: docker-build-it and
# docker-build-base-cache pass it to the devcontainer build, and base-cache-hash hashes it.
IT_TAGS = $(INT_FEATURE_TAGS)
# IT_HARNESS_TAGS is qrdbdharness.DefaultBuildTags: the tags the integration
# suite's harness builds qrdbd and qrdb under. The integration image prebuilds
# both with them (#2314); test/buildgates/integration_image_binaries_test.go
# fails when the two differ.
IT_HARNESS_TAGS := codec_json raft qrdb_ts qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql

.PHONY: print-it-harness-tags
print-it-harness-tags:
	@echo '$(IT_HARNESS_TAGS)'

# test-it-prebuild-trace is the integration image's fresh-volume check (#2314):
# from an empty build cache it runs the image's prebuilds of qrdbd and qrdb,
# then builds both as a feature run does (qrdbdharness.BuildBinary's default
# build) under go -x, and fails if that compiles any package.
.PHONY: test-it-prebuild-trace
test-it-prebuild-trace:
	QRDB_IT_PREBUILD_TRACE=1 $(GOTEST) -count=1 -run '^TestIntegrationPrebuildTrace$$' ./test/buildgates/

# concurrent-load tolerates a concurrent build of the same content-tagged image.
concurrent-load = || { status=$$?; id=$$(docker image inspect -f '{{.Id}}' '$(1)' 2>/dev/null) || exit $$status; echo "==> a concurrent build loaded $(1) first"; $(if $(2),printf '%s\n' "$$id" > '$(2)';) }

.PHONY: docker-build docker-build-toolchain docker-build-it toolchain-image docker-run
docker-build: docker-build-toolchain docker-build-it

# TOOLCHAIN_IIDFILE and IT_IIDFILE name the files each build writes its image ID to.
TOOLCHAIN_IIDFILE ?=
IT_IIDFILE ?=

# ci-image-shared-lock holds the image lock shared so a concurrent prune cannot remove the image.
ci-image-shared-lock = lock=$$(scripts/ci-image.sh lock-file 2>/dev/null) || lock=; \
	if [ -n "$$lock" ] && command -v flock >/dev/null 2>&1 && (: >>"$$lock") 2>/dev/null; then exec 9>>"$$lock" && flock -s 9; fi;

# ci-image-found <image>,<iidfile> is the reuse test of a docker-build-* target.
# Without an ID file it is the lookup of the shared content-hash tag. With one
# (CI, #1856), the image is held by the run's own tag before its ID is
# recorded, so another job retagging the shared tag and removing the image it
# named cannot take it from this job before its pin: the image this run
# already holds (the registry-cache pull step held it), else the one the
# shared tag names at the moment of the tag. scripts/ci-image.sh hold tags it
# and writes the ID file. It leaves the run's tag in $$rtag for the build.
ci-image-found = $(if $(2),{ rtag=$$(scripts/ci-image.sh run-tag '$(1)') || exit 1; ref='$(1)'; ! docker image inspect "$$rtag" >/dev/null 2>&1 || ref=$$rtag; docker image inspect "$$ref" >/dev/null 2>&1 && scripts/ci-image.sh hold '$(1)' "$$ref" '$(2)' >/dev/null; },id=$$(docker image inspect -f '{{.Id}}' '$(1)' 2>/dev/null))

docker-build-toolchain:
	$(REQUIRE_BUILDX)
	@# ci-template v1.30: the tag is the content hash, so an image already on
	@# this daemon (built here, or loaded by scripts/ci-image.sh) is the
	@# image this tree would build. CUSTOMIZE (go-qrdb, #1609): with
	@# CI_IMAGE_REGISTRY set, the image is pulled from it before a build, by
	@# the digest recorded in CI_IMAGE_DIGEST_DIR only, and a build is pushed
	@# to it and its digest recorded. An image already held with no usable
	@# record (an earlier push failed) is pushed again (registry-push
	@# --unrecorded); no push ever fails the target. Unset, every ci-image.sh
	@# call does nothing.
	@$(ci-image-shared-lock) $(if $(TOOLCHAIN_IIDFILE),rm -f '$(TOOLCHAIN_IIDFILE)';) \
	if $(call ci-image-found,$(TOOLCHAIN_IMAGE),$(TOOLCHAIN_IIDFILE)); then \
		echo "==> $(TOOLCHAIN_IMAGE) is already built on this daemon"; \
		docker tag '$(TOOLCHAIN_IMAGE)' '$(TOOLCHAIN_IMAGE)' >/dev/null 2>&1 || :; \
		scripts/ci-image.sh registry-push --unrecorded '$(TOOLCHAIN_IMAGE)' || :; \
	elif scripts/ci-image.sh registry-pull $(if $(TOOLCHAIN_IIDFILE),--hold '$(TOOLCHAIN_IIDFILE)') '$(TOOLCHAIN_IMAGE)'; then \
		:; \
	else \
		$(stage-gomodauth) \
		$(DEVCONTAINER_BUILD) $(if $(TOOLCHAIN_IIDFILE),--iidfile '$(TOOLCHAIN_IIDFILE)' -t "$$rtag") \
			--target toolchain -t $(TOOLCHAIN_IMAGE) . $(call concurrent-load,$(TOOLCHAIN_IMAGE),$(TOOLCHAIN_IIDFILE)); \
		$(if $(TOOLCHAIN_IIDFILE),scripts/ci-image.sh pin '$(TOOLCHAIN_IMAGE)' '$(TOOLCHAIN_IIDFILE)' >/dev/null || exit 1;) \
		scripts/ci-image.sh registry-push '$(TOOLCHAIN_IMAGE)'; \
	fi

# docker-build-it builds the integration image only when the daemon does not already hold IT_IMAGE.
docker-build-it:
	$(REQUIRE_BUILDX)
	@# CUSTOMIZE (go-qrdb): a digest reference names a pushed image; building one would mint a different image under its name (DS-3516)
	@case '$(IT_IMAGE)' in *@sha256:*) echo "ERROR: docker-build-it builds a tag, not $(IT_IMAGE): a digest reference names a pushed image" >&2; exit 1 ;; sha256:*) echo "ERROR: docker-build-it builds a tag, not $(IT_IMAGE): an image ID names a loaded image" >&2; exit 1 ;; esac
	@$(ci-image-shared-lock) $(if $(IT_IIDFILE),rm -f '$(IT_IIDFILE)';) \
	if $(call ci-image-found,$(IT_IMAGE),$(IT_IIDFILE)); then \
		echo "==> $(IT_IMAGE) is already built on this daemon"; \
		docker tag '$(IT_IMAGE)' '$(IT_IMAGE)' >/dev/null 2>&1 || :; \
		scripts/ci-image.sh registry-push --unrecorded '$(IT_IMAGE)' || :; \
	elif scripts/ci-image.sh registry-pull $(if $(IT_IIDFILE),--hold '$(IT_IIDFILE)') '$(IT_IMAGE)'; then \
		:; \
	else \
		$(stage-gomodauth) \
		$(DEVCONTAINER_BUILD) $(if $(IT_IIDFILE),--iidfile '$(IT_IIDFILE)' -t "$$rtag") \
			--build-arg APK_INDEX_SUM='$(APK_INDEX_SUM)' \
			--target integration -t $(IT_IMAGE) . $(call concurrent-load,$(IT_IMAGE),$(IT_IIDFILE)); \
		$(if $(IT_IIDFILE),scripts/ci-image.sh pin '$(IT_IMAGE)' '$(IT_IIDFILE)' >/dev/null || exit 1;) \
		scripts/ci-image.sh registry-push '$(IT_IMAGE)'; \
	fi

# docker-down-it removes a run's compose project but keeps its image, then
# sweeps the project's leftover volumes and the stale CI volumes of runs
# whose runner died before their own teardown (scripts/ci-sweep-volumes.sh).
# With IT_FEATURES set (the integration jobs set it in their env) it also
# removes each feature's own project, $(IT_PROJECT)-<feature>, which
# integration-test-features ran it under ($(IT_PROJECT)-<feature>-<leg> for a
# leg <feature>:<leg>): a job cancelled mid-feature leaves that project, not
# $(IT_PROJECT), on the runner.
.PHONY: docker-down-it
docker-down-it:
	@out=$$($(int-teardown-run) env QRDB_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		down --volumes --remove-orphans 2>&1) \
		|| { echo "docker-down-it: compose down of $(IT_PROJECT) failed:"; echo "$$out"; } || true
	@$(int-teardown-run) env IT_PROJECT='$(IT_PROJECT)' scripts/ci-sweep-volumes.sh --own || true
	@for f in $(subst :,-,$(IT_FEATURES)); do \
		p='$(IT_PROJECT)'-$$f; \
		out=$$($(int-teardown-run) env QRDB_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p "$$p" \
			down --volumes --remove-orphans 2>&1) \
			|| { echo "docker-down-it: compose down of $$p failed:"; echo "$$out"; } || true; \
		$(int-teardown-run) env IT_PROJECT="$$p" scripts/ci-sweep-volumes.sh --own || true; \
	done

# docker-sweep-it is ci-sweep-volumes.sh --own for $(IT_PROJECT) under the
# teardown bound (#2149): the soak job's "Tear down" step sweeps the volumes
# of every iteration's project ($(IT_PROJECT)-<n>) through it.
.PHONY: docker-sweep-it
docker-sweep-it:
	@$(int-teardown-run) env IT_PROJECT='$(IT_PROJECT)' scripts/ci-sweep-volumes.sh --own || true

# ci-image-prune and docker-sweep-stale are ci.yml's "Prune old CI images"
# (drop the CI images neither built nor tagged in the last 24 h, #1597) and
# "Sweep stale CI volumes" steps under the teardown bound (#2149): both run
# under always(), and a docker daemon that stops answering held the job
# until its limit. A timeout is reported and never fails the step.
.PHONY: ci-image-prune
ci-image-prune:
	@$(int-teardown-run) scripts/ci-image.sh prune 24 || true

.PHONY: docker-sweep-stale
docker-sweep-stale:
	@$(int-teardown-run) scripts/ci-sweep-volumes.sh || true

toolchain-image:
	@echo $(TOOLCHAIN_IMAGE)

# base-cache-hash prints the content hash of the devcontainer's stages up to the toolchain stage:
# modules, base and the integration image's dependency stages (integration-deps-list and
# integration-deps, #2419). It hashes their Dockerfile text, every file they COPY from the context,
# the scripts/itdeps program integration-deps-list runs (its non-test .go files), GO_IMAGE, APK_INDEX_SUM (base and integration-deps run `apk upgrade`, so a new Alpine index names a
# new hash) and the integration tag sets the dependency stages build under. The ghcr.io cache of
# those stages is tagged with it (scripts/ci-base-cache.sh). integration-deps-list bind-mounts the
# tree and copies nothing, so the tree is not in the hash: the dependency stages' cache holds main's
# dependency compiles, and a tree whose dependency lists match main's takes them from it.
ITDEPS_SRC = $(filter-out %_test.go,$(wildcard scripts/itdeps/*.go))
BASE_CACHE_STAGES = awk '/^FROM .* AS modules$$/ { p = 1 } /^FROM base AS toolchain$$/ { p = 0 } p' $(DEVCONTAINER_DIR)/Dockerfile
.PHONY: base-cache-hash
base-cache-hash:
	@set -e; \
	stages=$$($(BASE_CACHE_STAGES)); \
	printf '%s\n' "$$stages" | grep -q '^FROM .* AS base$$' || { echo "base-cache-hash: $(DEVCONTAINER_DIR)/Dockerfile has no modules and base stages" >&2; exit 1; }; \
	files=$$(printf '%s\n' "$$stages" | awk '$$1 == "COPY" && !/--from=/ { for (i = 2; i < NF; i++) if ($$i !~ /^--/) print $$i }'); \
	printf '%s\n' "$$stages" | grep -q '^FROM base AS integration-deps$$' || { echo "base-cache-hash: $(DEVCONTAINER_DIR)/Dockerfile has no integration-deps stage before the toolchain stage" >&2; exit 1; }; \
	{ echo '$(GO_IMAGE) $(APK_INDEX_SUM)'; echo '$(IT_TAGS) $(IT_HARNESS_TAGS)'; printf '%s\n' "$$stages"; sha256sum -- $$files $(ITDEPS_SRC); } | sha256sum | cut -c1-16

# docker-build-base-cache exports the build cache of the stages base-cache-hash covers to
# BASE_CACHE_TO, a registry --cache-to value; scripts/ci-base-cache.sh publish runs it on a push to
# main alone. Its target is integration-deps (#2419), built FROM base, so the export holds modules,
# base and the integration image's dependency compiles; the build arguments are docker-build-it's
# (DEVCONTAINER_BUILD_FLAGS carries GO_IMAGE, IT_TAGS and IT_HARNESS_TAGS; APK_INDEX_SUM is passed
# here as there), so docker-build-it's build of those stages matches them
# (test/buildgates/integration_image_deps_test.go compares the two commands' build arguments).
.PHONY: docker-build-base-cache
docker-build-base-cache:
	$(REQUIRE_BUILDX)
	@case '$(BASE_CACHE_TO)' in type=registry,ref=*) ;; *) echo "ERROR: BASE_CACHE_TO must be a registry --cache-to value" >&2; exit 2 ;; esac
	@$(stage-gomodauth) \
	DOCKER_BUILDKIT=1 docker buildx build $(DEVCONTAINER_BUILD_FLAGS) \
		--build-arg APK_INDEX_SUM='$(APK_INDEX_SUM)' \
		--cache-to '$(BASE_CACHE_TO)' --target integration-deps .

.PHONY: it-image
it-image:
	@echo $(IT_IMAGE)

# it-hash prints the integration image's content hash, IT_TAG, alone (#2177):
# scripts/ci-image-cache.sh keys the image's ghcr.io tag `<hash>-main` by it,
# so a step that names the image by another tag (IT_IMAGE=<a tag of its own>)
# still publishes and looks up the tag of this content.
.PHONY: it-hash
it-hash:
	@echo $(IT_TAG)

# docker-run runs CMD in the toolchain compose service.
CMD ?= make build
docker-run: docker-build-toolchain
	QRDB_TOOLCHAIN_TAG=$(TOOLCHAIN_TAG) QRDB_UID=$$(id -u) QRDB_GID=$$(id -g) \
		docker compose -f $(DEVCONTAINER_COMPOSE) -p qrdb-tc-$(DOCKER_TAG) run --rm toolchain sh -c '$(CMD)'

# trivy-image scans the integration image.
TRIVY_IMAGE_INPUT ?=
TRIVY_IMAGE_MODCACHE := /gomodcache
.PHONY: trivy-image
trivy-image:
	$(call require-scanner,trivy,$(TRIVY_INSTALL))
	$(trivy-certified-db)
	trivy image --severity $(TRIVY_GATE_SEVERITY) --exit-code 1 --skip-db-update --ignore-unfixed --skip-dirs $(TRIVY_IMAGE_MODCACHE) $(if $(TRIVY_IMAGE_INPUT),--input $(TRIVY_IMAGE_INPUT),$(IT_IMAGE))

# Dev Cluster (local 3-node cluster for testing)

DEV_CLUSTER_DATA := ./data

.PHONY: dev-cluster
dev-cluster: build-server
	@echo "==> Starting 3-node dev cluster..."
	@mkdir -p $(DEV_CLUSTER_DATA)
	@./bin/qrdbd start \
		--discovery static \
		--peers "1=127.0.0.1:63001,2=127.0.0.1:63011,3=127.0.0.1:63021" \
		--replica-id 1 --shard-id 1 \
		--listen 0.0.0.0:63001 --raft-address 127.0.0.1:63001 \
		--admin-port 63002 --grpc-port 63003 \
		--data-dir $(DEV_CLUSTER_DATA)/1 \
		--log-level info &
	@sleep 1
	@./bin/qrdbd start \
		--discovery static \
		--peers "1=127.0.0.1:63001,2=127.0.0.1:63011,3=127.0.0.1:63021" \
		--replica-id 2 --shard-id 1 \
		--listen 0.0.0.0:63011 --raft-address 127.0.0.1:63011 \
		--admin-port 63012 --grpc-port 63013 \
		--data-dir $(DEV_CLUSTER_DATA)/2 \
		--log-level info &
	@sleep 1
	@./bin/qrdbd start \
		--discovery static \
		--peers "1=127.0.0.1:63001,2=127.0.0.1:63011,3=127.0.0.1:63021" \
		--replica-id 3 --shard-id 1 \
		--listen 0.0.0.0:63021 --raft-address 127.0.0.1:63021 \
		--admin-port 63022 --grpc-port 63023 \
		--data-dir $(DEV_CLUSTER_DATA)/3 \
		--log-level info &
	@echo "Dev cluster started (PIDs: $$(pgrep -f 'qrdbd start' | tr '\n' ' '))"
	@echo "  Node 1: admin=:63002 grpc=:63003 raft=:63001"
	@echo "  Node 2: admin=:63012 grpc=:63013 raft=:63011"
	@echo "  Node 3: admin=:63022 grpc=:63023 raft=:63021"

.PHONY: dev-cluster-stop
dev-cluster-stop:
	@echo "==> Stopping dev cluster..."
	@pkill -f 'qrdbd start' 2>/dev/null || true
	@echo "Dev cluster stopped"

.PHONY: dev-cluster-clean
dev-cluster-clean: dev-cluster-stop
	@echo "==> Cleaning dev cluster data..."
	@rm -rf $(DEV_CLUSTER_DATA)/1 $(DEV_CLUSTER_DATA)/2 $(DEV_CLUSTER_DATA)/3
	@echo "Dev cluster data cleaned"


# Vector GPU

PKG_VECTOR_GPU     := ./pkg/vector/gpu/...
PKG_EMBEDDING      := ./pkg/embedding/...
PKG_RAG            := ./pkg/rag/...
PKG_RAG_CHUNKER    := ./pkg/rag/chunker/...

.PHONY: test-vector-gpu
test-vector-gpu: ## Run GPU stub/detection unit tests
	$(GOTEST) $(TAG_FLAG) $(PKG_VECTOR_GPU)

.PHONY: test-vector-gpu-real
test-vector-gpu-real: ## Run GPU tests against real NVIDIA hardware (requires gpu build tag)
	$(GOTEST) -tags "$(strip $(BUILD_TAGS)) gpu" $(PKG_VECTOR_GPU)

.PHONY: bench-vector-gpu
bench-vector-gpu: ## Run GPU index benchmarks (requires gpu build tag and NVIDIA hardware)
	$(GO) test -tags "$(strip $(BUILD_TAGS)) gpu" -bench=. -benchmem $(PKG_VECTOR_GPU)

.PHONY: coverage-vector-gpu
coverage-vector-gpu: | _cover-dir ## Generate GPU package coverage
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/vector-gpu.out $(PKG_VECTOR_GPU)
	$(call check-coverage,$(COVER_DIR)/vector-gpu.out,vector-gpu)

# Embedding

.PHONY: test-embedding
test-embedding: ## Run embedding package unit tests
	$(GOTEST) $(TAG_FLAG) $(PKG_EMBEDDING)

.PHONY: bench-embedding
bench-embedding: ## Run embedding package benchmarks
	$(GO) test $(TAG_FLAG) -bench=. -benchmem $(PKG_EMBEDDING)

.PHONY: coverage-embedding
coverage-embedding: | _cover-dir ## Generate embedding package coverage
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/embedding.out $(PKG_EMBEDDING)
	$(call check-coverage,$(COVER_DIR)/embedding.out,embedding)

# RAG

.PHONY: test-rag
test-rag: ## Run RAG package unit tests
	$(GOTEST) $(TAG_FLAG) $(PKG_RAG)

.PHONY: test-rag-chunker
test-rag-chunker: ## Run RAG chunker unit tests
	$(GOTEST) $(TAG_FLAG) $(PKG_RAG_CHUNKER)

.PHONY: bench-rag
bench-rag: ## Run RAG package benchmarks
	$(GO) test $(TAG_FLAG) -bench=. -benchmem $(PKG_RAG)

.PHONY: bench-rag-chunker
bench-rag-chunker: ## Run RAG chunker benchmarks
	$(GO) test $(TAG_FLAG) -bench=. -benchmem $(PKG_RAG_CHUNKER)

.PHONY: coverage-rag
coverage-rag: | _cover-dir ## Generate RAG package coverage
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/rag.out $(PKG_RAG)
	$(call check-coverage,$(COVER_DIR)/rag.out,rag)

.PHONY: coverage-rag-chunker
coverage-rag-chunker: | _cover-dir ## Generate RAG chunker coverage
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/rag-chunker.out $(PKG_RAG_CHUNKER)
	$(call check-coverage,$(COVER_DIR)/rag-chunker.out,rag-chunker)

# Integration test targets for embedding, RAG and GPU

# Stacked compose files for the opt-in Ollama embedding overlay.
EMBEDDING_COMPOSE := -f docker-compose.yml -f docker-compose.embedding.yml

.PHONY: integration-test-embedding
integration-test-embedding: integration-image ## Run embedding e2e tests (opt-in Ollama overlay)
	@echo "==> Running embedding integration tests (Ollama overlay)..."
	@cd test/integration/api && $(int-preclean) '$(INT_PROJECT)' docker compose $(EMBEDDING_COMPOSE) -p $(INT_PROJECT)
	@$(stage-gomodauth) \
	set +e; \
	cd test/integration/api && \
		$(int-build-bins) && \
		INTEGRATION_TEST_PKGS='./test/integration/api/...' \
		INTEGRATION_RUN='Embedding' \
		docker compose $(EMBEDDING_COMPOSE) -p $(INT_PROJECT) up --build --abort-on-container-exit integration-tests; \
		rc=$$?; \
		$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT) INT_COMPOSE_FILES='$(EMBEDDING_COMPOSE)'; \
		exit $$rc

# Not named integration-test-rag, which would shadow the integration-test-% pattern rule.
.PHONY: integration-test-rag-ollama
integration-test-rag-ollama: integration-image ## Run RAG e2e tests (opt-in Ollama overlay)
	@echo "==> Running RAG integration tests (Ollama overlay)..."
	@cd test/integration/api && $(int-preclean) '$(INT_PROJECT)' docker compose $(EMBEDDING_COMPOSE) -p $(INT_PROJECT)
	@$(stage-gomodauth) \
	set +e; \
	cd test/integration/api && \
		$(int-build-bins) && \
		INTEGRATION_TEST_PKGS='./test/integration/api/...' \
		INTEGRATION_RUN='RAG' \
		docker compose $(EMBEDDING_COMPOSE) -p $(INT_PROJECT) up --build --abort-on-container-exit integration-tests; \
		rc=$$?; \
		$(MAKE) -s -C $(CURDIR) integration-down INT_PROJECT=$(INT_PROJECT) INT_COMPOSE_FILES='$(EMBEDDING_COMPOSE)'; \
		exit $$rc

# Combined new-package targets

.PHONY: test-all-new
test-all-new: test-embedding test-rag test-rag-chunker coverage-vector-gpu ## Run all new-package tests and GPU coverage

# Vector flat index

.PHONY: test-vector-flat
test-vector-flat: ## Run FLAT index unit tests
	$(GOTEST) -tags qrdb_vector -count=1 ./pkg/vector/flat/...

.PHONY: bench-vector-flat
bench-vector-flat: ## Run FLAT index benchmarks
	go test -tags qrdb_vector -bench=. -benchmem -count=3 ./pkg/vector/flat/...

.PHONY: coverage-vector-flat
coverage-vector-flat: ## Generate FLAT index coverage
	go test -tags qrdb_vector -coverprofile=coverage-vector-flat.out -covermode=atomic ./pkg/vector/flat/...
	go tool cover -func=coverage-vector-flat.out


# Scalar index

.PHONY: test-vector-scalar-index
test-vector-scalar-index: ## Run scalar index unit tests
	$(GOTEST) $(TAG_FLAG) ./pkg/vector/scalar/...

.PHONY: bench-vector-scalar-index
bench-vector-scalar-index: ## Run scalar index benchmarks
	$(GO) test $(TAG_FLAG) -bench='Benchmark.*' -benchmem -count=3 ./pkg/vector/scalar/...

.PHONY: coverage-vector-scalar-index
coverage-vector-scalar-index: | _cover-dir ## Generate scalar index coverage report
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/vector-scalar-index.out ./pkg/vector/scalar/...
	$(call check-coverage,$(COVER_DIR)/vector-scalar-index.out,vector-scalar-index)

# Vector quantization

.PHONY: test-vector-quantization
test-vector-quantization: ## Run quantization unit tests
	$(GOTEST) $(TAG_FLAG) ./pkg/vector/quantization/...

.PHONY: bench-vector-quantization
bench-vector-quantization: ## Run quantization benchmarks
	$(GO) test $(TAG_FLAG) -bench=. -benchmem -count=3 ./pkg/vector/quantization/...

.PHONY: coverage-vector-quantization
coverage-vector-quantization: | _cover-dir ## Generate quantization coverage report
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/vector-quantization.out ./pkg/vector/quantization/...
	$(call check-coverage,$(COVER_DIR)/vector-quantization.out,vector-quantization)

# Shared k-means (pkg/vector/kmeans).

.PHONY: test-vector-kmeans
test-vector-kmeans: ## Run shared k-means unit tests
	$(GOTEST) $(TAG_FLAG) ./pkg/vector/kmeans/...

.PHONY: bench-vector-kmeans
bench-vector-kmeans: ## Run shared k-means benchmarks
	$(GO) test $(TAG_FLAG) -bench=. -benchmem -count=3 ./pkg/vector/kmeans/...

.PHONY: coverage-vector-kmeans
coverage-vector-kmeans: | _cover-dir ## Generate shared k-means coverage report
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/vector-kmeans.out ./pkg/vector/kmeans/...
	$(call check-coverage,$(COVER_DIR)/vector-kmeans.out,vector-kmeans)

# Bloom filter

.PHONY: test-vector-bloom
test-vector-bloom: ## Run bloom filter unit tests
	$(GOTEST) $(TAG_FLAG) ./pkg/vector/bloom/...

.PHONY: bench-vector-bloom
bench-vector-bloom: ## Run bloom filter benchmarks
	$(GO) test $(TAG_FLAG) -bench="Benchmark.*" -benchmem -count=3 ./pkg/vector/bloom/...

.PHONY: coverage-vector-bloom
coverage-vector-bloom: | _cover-dir ## Generate bloom filter coverage report
	$(GOTEST) $(TAG_FLAG) -coverprofile=$(COVER_DIR)/vector-bloom.out ./pkg/vector/bloom/...
	$(call check-coverage,$(COVER_DIR)/vector-bloom.out,vector-bloom)

# GORM conformance suite

GORM_DIR  := sdk/go/gorm/conformance
# GORM_TAGS is gormconformance plus the tags it needs to build.
GORM_TAGS := gormconformance,codec_json,raft,qrdb_sql,qrdb_embedded

.PHONY: test-gorm
test-gorm: ## Compile-check the GORM conformance harness (does not run the suite)
	cd $(GORM_DIR) && go vet -tags "$(GORM_TAGS)" ./...

.PHONY: coverage-gorm
coverage-gorm: | _cover-dir ## Generate coverage for the node-target GORM conformance run (not COVER_MIN-gated: this suite is expected red)
	cd $(GORM_DIR) && GORM_QRDB_TARGET=node go test -tags $(GORM_TAGS) -count=1 -coverprofile=coverage.out ./... ; \
	go tool cover -func=coverage.out
	cp $(GORM_DIR)/coverage.out $(COVER_DIR)/gorm-node.out

.PHONY: gorm-suite-sync
gorm-suite-sync: ## Fetch/verify/materialize the upstream GORM test suite (see GORM_SUITE.lock)
	cd $(GORM_DIR) && go run sync.go

.PHONY: gorm-suite-clean
gorm-suite-clean: ## Remove the materialized upstream GORM test suite
	cd $(GORM_DIR) && go run sync.go -clean

.PHONY: conformance-test-gorm-node
conformance-test-gorm-node: gorm-suite-sync ## Run+reconcile the GORM suite with the stock MySQL dialector over a complete in-process node
	cd $(GORM_DIR) && go run runner.go -target=node

.PHONY: conformance-test-gorm-mysql
conformance-test-gorm-mysql: build-server gorm-suite-sync ## Run+reconcile the GORM suite over qrdb's MySQL wire protocol server
	cd $(GORM_DIR) && go run runner.go -target=mysql

.PHONY: conformance-test-gorm-pgsql
conformance-test-gorm-pgsql: build-server gorm-suite-sync ## Run+reconcile the GORM suite over qrdb's PostgreSQL wire protocol server
	cd $(GORM_DIR) && go run runner.go -target=pgsql

.PHONY: conformance-test-gorm
conformance-test-gorm: conformance-test-gorm-node conformance-test-gorm-mysql conformance-test-gorm-pgsql ## Run all three GORM conformance targets

.PHONY: bench-gorm
bench-gorm: gorm-suite-sync ## Run GORM's own upstream benchmarks against the in-process node target
	cd $(GORM_DIR) && GORM_QRDB_TARGET=node go test -tags $(GORM_TAGS) -run '^$$' -bench=. -benchmem -count=1 ./...

# Help

.PHONY: help
help:
	@echo "go-qrdb Build System"
	@echo ""
	@echo "Primary:"
	@echo "  all                    Build, test, and lint (default)"
	@echo "  build                  Compile headless server and client binaries (as build-headless)"
	@echo "  build-headless         Compile headless server and client binaries (no frontend)"
	@echo "  build-server           Compile headless daemon binary to bin/qrdbd"
	@echo "  build-server-webui     Compile bin/qrdbd around a bundle staged in cmd/qrdbd/webui_dist"
	@echo "  clean                  Remove build artifacts, coverage, and frontend"
	@echo "  proto                  Regenerate protobuf code"
	@echo ""
	@echo "Frontend & SDK:"
	@echo "  install-sdk            Install TypeScript SDK dependencies"
	@echo "  build-sdk              Build TypeScript SDK"
	@echo ""
	@echo "Feature flags (default: enabled):"
	@echo "  WITH_QRDB_TS=0         Disable time-series support"
	@echo "  WITH_QRDB_VECTOR=0     Disable vector support"
	@echo "  WITH_QRDB_VLOG=0       Disable verifiable-log head signing"
	@echo "  WITH_QRDB_MYSQL=0      Disable MySQL wire protocol support"
	@echo "  WITH_QRDB_PGSQL=0      Disable PostgreSQL wire protocol support"
	@echo "  WITH_QRDB_ETCD=0       Disable etcd wire protocol support"
	@echo "  WITH_QRDB_GPU=1        Enable GPU acceleration (requires NVIDIA)"
	@echo ""
	@echo "Unit Tests:"
	@echo "  test                   Run all unit tests with race detector"
	@echo "  test-<pkg>             Run tests for a specific package"
	@echo "    packages: config, dao, service, store, rest, grpc, quic, mcp, server,"
	@echo "              cmd, database, protocol, mvcc, watch, consistency, lease, index,"
	@echo "              timeseries, writemode, batch, crypto-aesgcm, crypto-mem,"
	@echo "              crypto-shamir, statemachine, seal, tenant, kvstore, storage,"
	@echo "              storage-file, shard, sdk, embedding, rag, rag-chunker,"
	@echo "              vector-gpu, vector-gpu-real"
	@echo ""
	@echo "E2E Tests (Playwright):"
	@echo ""
	@echo "Integration Tests (devcontainer with qrdbd + all protocols):"
	@echo "  integration-test           The CI stage: every self-spawned suite in the integration image (IT_FEATURE=<f> for one)"
	@echo "  integration-test-features  Each feature in IT_FEATURES=\"<f> ...\", past a failing one (IT_FEATURES_IN=host|image)"
	@echo "  integration-test-docker    The Docker api suites: auth, standalone and cluster stacks"
	@echo "  integration-test-api       The standalone multi-protocol suite (integration-test-standalone)"
	@echo "  integration-test-gpu       Run GPU-accelerated integration tests"
	@echo "  integration-test-embedding Run embedding integration tests"
	@echo "  integration-test-rag-ollama Run RAG e2e tests (Ollama overlay)"
	@echo "  integration-test-<feature> Run one feature's non-Docker tests (test/integration/features.mk)"
	@echo "  integration-test-auto      Auto-detect GPU, fallback to CPU"
	@echo "  integration-test-local     Run integration tests locally (requires running qrdbd)"
	@echo ""
	@echo "Benchmarks (run in devcontainer automatically):"
	@echo "  bench-qrdb-kv         Run fair KV benchmarks (KV_BENCHTIME=5s)"
	@echo "  bench-qrdb-kv-quic    Run native QUIC KV benchmarks"
	@echo "  bench-etcd-compare    Run QRDB etcd API vs real etcd comparison"
	@echo "  bench-etcd-qrdb       Run QRDB etcd API benchmarks only"
	@echo "  bench-etcd-server     Run real etcd server benchmarks only"
	@echo "  perf-docs             Run full fair comparison, generate charts + RESULTS.md"
	@echo ""
	@echo "Coverage (minimum $(COVER_MIN)%):"
	@echo "  coverage               Run total coverage report"
	@echo "  coverage-<pkg>         Run coverage for a specific package"
	@echo "    packages: config, dao, service, store, rest, grpc, quic, mcp, server,"
	@echo "              cmd, database, protocol, mvcc, watch, consistency, lease, index,"
	@echo "              timeseries, writemode, batch, crypto-aesgcm, crypto-mem,"
	@echo "              crypto-shamir, statemachine, seal, tenant, kvstore, storage,"
	@echo "              storage-file, shard, sdk, embedding, rag, rag-chunker, vector-gpu"
	@echo ""
	@echo "CI Pipeline (runs in devcontainer):"
	@echo "  ci                     Run full CI pipeline (fmt, vet, lint, gosec, vuln, build, test)"
	@echo ""
	@echo "Linting:"
	@echo "  lint                   Run golangci-lint"
	@echo "  vet                    Run go vet"
	@echo "  vet-tags               Run go vet over every DECLARED build-tag combination"
	@echo "  print-tag-sets         Print the declared build-tag combinations, one per line"
	@echo "  fmt                    Check gofmt formatting"
	@echo "  fmt-check              Same check as fmt"
	@echo ""
	@echo "Release (see the release-alpha comment block for the full contract):"
	@echo "  changelog-assemble VERSION=X.Y.Z-alpha   Move changelog.d/ and [Unreleased]"
	@echo "                         into a new release section and write VERSION; commit"
	@echo "                         that bump on main before release-alpha"
	@echo "  release-alpha VERSION=vX.Y.Z-alpha   Cut and publish a signed release"
	@echo "                         Fetches tags from the release remote first (adds"
	@echo "                         refs, prunes nothing), then cuts signed tags for"
	@echo "                         the root and every sdk/ module (VERSION is never"
	@echo "                         written here; it must already be on HEAD), and"
	@echo "                         pushes exactly those refs atomically."
	@echo "  check-tag-lockstep     Audit root and nested-module tags for lockstep"
	@echo "  check-version-reconciled [RELEASE_TAG=vX.Y.Z-alpha]"
	@echo "                         Reconcile VERSION, CHANGELOG and tag"
	@echo "  test-release-alpha     Regression tests for the release-alpha recipe"
	@echo "  test-tag-lockstep      Regression tests for the lockstep check"
	@echo "  test-version-reconciled  Regression tests for the reconciliation check"
	@echo ""
	@echo "Security:"
	@echo "  security               Blocking suite: gosec, govulncheck, go mod verify, trivy"
	@echo "  deps-check             Fail on a direct dependency behind its latest release without a go.mod reason"
	@echo "  gosec                  Run gosec security scanner"
	@echo "  vuln                   Run govulncheck vulnerability scanner"
	@echo "  vulncheck              Alias for vuln (root + sdk/go)"
	@echo "  trivy                  Blocking trivy leg (CRITICAL/HIGH)"
	@echo "  trivy-report           Sub-threshold advisories (MEDIUM/LOW + UNKNOWN); blocks no merge"
	@echo ""
	@echo "Dev Cluster:"
	@echo "  dev-cluster              Start a local 3-node cluster"
	@echo "  dev-cluster-stop         Stop the local dev cluster"
	@echo "  dev-cluster-clean        Stop and remove dev cluster data"
	@echo ""
	@echo "Docker:"
	@echo "  docker-build                 Build the CI toolchain and integration images (build/docker/devcontainer)"
	@echo "  docker-run CMD=...           Run CMD in the toolchain compose service (checkout bind-mounted)"
	@echo "  toolchain-image              Print the content-hashed toolchain image tag"
	@echo "  trivy-image                  Scan the integration image (IT_IMAGE) with trivy"
	@echo "  docker-down-it               Remove an integration-test run's stack, keeping its image (IT_PROJECT)"
	@echo "  it-image                     Print the integration image's content-addressed name (IT_IMAGE)"
	@echo "  it-hash                      Print the integration image's content hash (IT_TAG)"
	@echo "  docker-build-release         Build production image"
	@echo "  docker-run-release           Run production container"
	@echo "  docker-run-devcontainer      Run devcontainer shell"
	@echo ""
	@echo "GORM Conformance (separate module at sdk/go/gorm/conformance; RED by design, see README):"
	@echo "  gorm-suite-sync                  Fetch/verify/materialize the upstream GORM test suite"
	@echo "  gorm-suite-clean                 Remove the materialized upstream GORM test suite"
	@echo "  test-gorm                        Compile-check the harness (go vet -tags gormconformance)"
	@echo "  conformance-test-gorm-node       Run+reconcile against an in-process qrdb node"
	@echo "  conformance-test-gorm-mysql      Run+reconcile over qrdb's MySQL wire protocol server"
	@echo "  conformance-test-gorm-pgsql      Run+reconcile over qrdb's PostgreSQL wire protocol server"
	@echo "  conformance-test-gorm            Run all three GORM conformance targets"
	@echo "  bench-gorm                       Run GORM's own upstream benchmarks (node target)"
	@echo "  coverage-gorm                    Generate coverage for the node-target run"

# SUBMODULE_TAGS is discovered from the module graph, not declared.
override SUBMODULE_TAGS := $(shell ./scripts/lockstep-modules.sh 2>/dev/null)
# Builds never resolve through a workspace.
export GOWORK=off

# deps-latest picks the highest tag including -alpha prereleases; release-alpha publishes this repository's next -alpha tag.

.PHONY: release-alpha deps-latest

# release-alpha cuts the next -alpha tag for the root module and its lockstep submodules.
VERSION        :=
AGENT_GIT      := agent-git.sh
REPO_NAME      := go-qrdb
RELEASE_REMOTE := dev

release-alpha: override export REL_VERSION        := $(value VERSION)
release-alpha: override export REL_REMOTE         := $(value RELEASE_REMOTE)
release-alpha: override export REL_REPO           := $(value REPO_NAME)
release-alpha: override export REL_AGENT_GIT      := $(value AGENT_GIT)
release-alpha: override export REL_SUBMODULE_TAGS := $(value SUBMODULE_TAGS)

# Record each release input's origin so values from the environment or make -e are refused.
release-alpha: override export REL_ORIGIN_VERSION := $(origin VERSION)
release-alpha: override export REL_ORIGIN_REMOTE  := $(origin RELEASE_REMOTE)
release-alpha: override export REL_ORIGIN_REPO    := $(origin REPO_NAME)
release-alpha: override export REL_ORIGIN_AGENT   := $(origin AGENT_GIT)
release-alpha: override export REL_ORIGIN_SUBMOD  := $(origin SUBMODULE_TAGS)

# check-public-releasable and check-tag-lockstep are the offline pre-checks before the network.
release-alpha: check-public-releasable check-tag-lockstep
	@for o in "VERSION=$$REL_ORIGIN_VERSION" "RELEASE_REMOTE=$$REL_ORIGIN_REMOTE" "REPO_NAME=$$REL_ORIGIN_REPO" "AGENT_GIT=$$REL_ORIGIN_AGENT" "SUBMODULE_TAGS=$$REL_ORIGIN_SUBMOD"; do \
	  case "$${o#*=}" in \
	    environment|"environment override") echo "ERROR: $${o%%=*} is coming from the ENVIRONMENT, not from this Makefile or the command line. That happens under make -e, including an inherited MAKEFLAGS=-e that nobody typed, and it lets an exported value choose the version or the push destination for a release that cannot be retracted. Pass release inputs on the command line: make release-alpha VERSION=vX.Y.Z-alpha"; exit 1 ;; \
	  esac; \
	done
	@test -n "$$REL_VERSION" || { echo 'ERROR: state the version explicitly: make release-alpha VERSION=vX.Y.Z-alpha (release-versioning.md decides patch-vs-minor - the recipe refuses to guess)'; exit 1; }
	@printf '%s' "$$REL_VERSION" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-alpha$$' || { echo "ERROR: VERSION is not of the form vX.Y.Z-alpha (no leading zeroes): $$REL_VERSION"; exit 1; }
	@./scripts/check-root-require-version.sh "$$REL_VERSION"
	@test "$$(git rev-parse --abbrev-ref HEAD)" = main || { echo "ERROR: releases are cut from main; you are on $$(git rev-parse --abbrev-ref HEAD). Pushing HEAD would publish this branch."; exit 1; }
# The working tree must be clean before anything with a side effect.
	@test -z "$$(git status --porcelain)" || { echo 'ERROR: working tree not clean'; exit 1; }
	@HEAD_VERSION=$$(git show HEAD:VERSION 2>/dev/null | tr -d '[:space:]'); \
	test "$$HEAD_VERSION" = "$${REL_VERSION#v}" || { echo "ERROR: VERSION on HEAD names $${HEAD_VERSION:-nothing}, not $${REL_VERSION#v}; merge the VERSION/CHANGELOG bump first. VERSION is authoritative: this recipe tags the commit that names the release and never writes VERSION itself"; exit 1; }
	@test "$$(git cat-file commit HEAD | grep -c '^gpgsig')" -eq 1 || { echo 'ERROR: HEAD names this release but carries no SSH signature. main enforces signed commits, so an unsigned HEAD means this clone is not what main holds'; exit 1; }
	@test -n "$$REL_REPO" || { echo 'ERROR: REPO_NAME is empty - set it to the literal repo name, never the checkout directory name'; exit 1; }
	@printf '%s' "$$REL_REPO" | grep -Eq '^[A-Za-z0-9][A-Za-z0-9._-]*$$' || { echo "ERROR: REPO_NAME is not a plain repo name: $$REL_REPO"; exit 1; }
	@command -v "$$REL_AGENT_GIT" >/dev/null 2>&1 || { echo "ERROR: AGENT_GIT does not resolve to an executable: $$REL_AGENT_GIT. Every git write in this recipe signs through it, and a bad path must fail before VERSION is written. Put agent-git.sh on PATH or pass AGENT_GIT=/path/to/agent-git.sh"; exit 1; }
	@test -n "$$REL_REMOTE" || { echo 'ERROR: RELEASE_REMOTE is empty - set it to the forge remote dev'; exit 1; }
# The release remote must resolve, and must fetch and push in one place.
	@EFF_URLS=$$(git remote get-url --all "$$REL_REMOTE" 2>/dev/null) || { echo "ERROR: no git remote named $$REL_REMOTE. version-control.md names the forge remote dev; if this clone calls it something else pass RELEASE_REMOTE=<name>. The duplicate-tag check cannot answer against a remote that does not resolve, and refusing here is the difference between a clear error and a release that half-happens"; exit 1; }; \
	EFF_PUSH=$$(git remote get-url --push --all "$$REL_REMOTE" 2>/dev/null) || { echo "ERROR: could not read the push URLs of $$REL_REMOTE. Refusing to publish to a remote this recipe cannot fully inspect"; exit 1; }; \
	CFG_URLS=$$(git config --get-all "remote.$$REL_REMOTE.url" 2>/dev/null || true); \
	CFG_PUSH=$$(git config --get-all "remote.$$REL_REMOTE.pushurl" 2>/dev/null || true); \
	test -n "$$CFG_PUSH" || CFG_PUSH="$$CFG_URLS"; \
	test "$$CFG_URLS" = "$$CFG_PUSH" || { echo "ERROR: $$REL_REMOTE fetches from [$$CFG_URLS] but pushes to [$$CFG_PUSH]. When a push cannot be confirmed, this recipe asks the remote what it holds - and that query reads the FETCH url. On a split remote it would be interrogating one server about what it wrote to another, and could answer 'nothing was published' about a live release. Point both at the same place, or release through a remote that does"; exit 1; }
# Fetch tags before auditing them.
	@echo "release-alpha: fetching tags from $$REL_REMOTE into this clone. This ADDS refs and prunes nothing; the lockstep audit below is only as good as the tag set this clone can see."
	@git fetch --quiet --tags "$$REL_REMOTE" || { echo "ERROR: could not fetch tags from $$REL_REMOTE. The lockstep audit is only as good as the tag set this clone can see, and a stale clone hides a skew that is already published"; exit 1; }
# The historical audit runs at the script's default.
	@./scripts/check-tag-lockstep.sh || { echo "ERROR: the published tag set is not in lockstep. This is the audit that matters: the prerequisite ran before the fetch above and saw only this clone's tags. Fix the published skew before cutting a release on top of it"; exit 1; }
	@REMOTE_MAIN=$$(git ls-remote "$$REL_REMOTE" refs/heads/main 2>/dev/null | awk '{print $$1}'); \
	test -n "$$REMOTE_MAIN" && test "$$REMOTE_MAIN" = "$$(git rev-parse HEAD)" || { echo "ERROR: HEAD $$(git rev-parse --short HEAD) is not what $$REL_REMOTE main holds ($${REMOTE_MAIN:-unreadable}). A release tags the reviewed VERSION/CHANGELOG commit once it is merged: merge the bump first, then release from that exact commit"; exit 1; }
# Re-check the discovered nested modules against the filesystem; an empty discovery is refused.
	@test -n "$$REL_SUBMODULE_TAGS" || { echo 'ERROR: no nested modules were discovered under sdk/. A release with no lockstep leg is exactly the skew this recipe exists to prevent, so an empty discovery is refused rather than read as "there are none"'; exit 1; }
	@case " $$REL_SUBMODULE_TAGS " in \
	  *" sdk/go "*) : ;; \
	  *) echo "ERROR: the discovered lockstep set does not contain sdk/go: $$REL_SUBMODULE_TAGS. sdk/go is this repository's published SDK and every release has carried its tag; a discovery that lost it is broken, not a repository that stopped having one"; exit 1 ;; \
	esac
	@for s in $$REL_SUBMODULE_TAGS; do \
	  printf '%s' "$$s" | grep -Eq '^[A-Za-z0-9][A-Za-z0-9._/-]*$$' || { echo "ERROR: discovered module path is not a plain path: $$s"; exit 1; }; \
	  test -f "$$s/go.mod" || { echo "ERROR: $$s was discovered as a lockstep module but has no go.mod now. Discovery runs at parse time; this is the check that it still describes the tree being tagged"; exit 1; }; \
	done
# Every discovered module must be declared releasable against an existing version or the one being cut.
	@for s in $$REL_SUBMODULE_TAGS; do \
	  b=$$(./scripts/lockstep-modules.sh --baseline "$$s" . 2>/dev/null) || { echo "ERROR: $$s is discovered as a lockstep module but is not declared in lockstep-baseline. An undeclared module would be tagged without anyone having decided it should be released. Add a line for it - a version, or 'unreleased'"; exit 1; }; \
	  test "$$b" != unreleased || { echo "ERROR: $$s is declared 'unreleased' in lockstep-baseline, so this release will not cut a tag for it - and a release that silently omits a discovered module is the skew this recipe exists to prevent. Decide: set its baseline to the version being cut, or remove the module from sdk/. For sdk/go/gorm/conformance that decision is go-qrdb#50's"; exit 1; }; \
	  test "$$b" = "$$REL_VERSION" || git rev-parse -q --verify "refs/tags/$$b" >/dev/null || { echo "ERROR: $$s has baseline $$b in lockstep-baseline, but no root tag $$b exists and it is not the version being cut ($$REL_VERSION). The audit would report that module 'pending' and skip its history scan FOREVER, so every later release could omit its counterpart without failing. A baseline may name a tag that does not exist ONLY when it is the release being cut - that is how a module's first release works"; exit 1; }; \
	done
# Each lockstep submodule must pass go mod tidy -diff before it is tagged.
	@for s in $$REL_SUBMODULE_TAGS; do \
	  ( cd "$$s" && go mod tidy -diff >/dev/null 2>&1 ) || { echo "ERROR: $$s does not resolve standalone: its go.mod does not match its own sources (go mod tidy -diff reports changes, or the module graph will not load). A lockstep tag is permanent and consumers resolve it, so this refuses rather than publish a reference that cannot be resolved. There is no override. If this is sdk/go/gorm/conformance, it is go-qrdb#50's remaining work"; exit 1; }; \
	done
	@TAGS="$$REL_VERSION"; for s in $$REL_SUBMODULE_TAGS; do TAGS="$$TAGS $$s/$$REL_VERSION"; done; \
	for t in $$TAGS; do \
	  ! git rev-parse -q --verify "refs/tags/$$t" >/dev/null || { echo "ERROR: tag $$t already exists locally"; exit 1; }; \
	  rc=0; git ls-remote --exit-code --tags "$$REL_REMOTE" "refs/tags/$$t" >/dev/null 2>&1 || rc=$$?; \
	  case "$$rc" in \
	    0) echo "ERROR: tag $$t already exists on $$REL_REMOTE (a local check alone would miss this and fail the push AFTER committing VERSION)"; exit 1 ;; \
	    2) : ;; \
	    *) echo "ERROR: could not reach $$REL_REMOTE to check whether tag $$t exists. Refusing to continue: an unreachable remote is not an absent tag"; exit 1 ;; \
	  esac; \
	done
	@d=$$(mktemp -d); test -n "$$d" || { echo 'ERROR: could not create a temporary directory for the CHANGELOG pre-flight'; exit 1; }; \
	printf '%s\n' "$${REL_VERSION#v}" > "$$d/VERSION"; \
	cp CHANGELOG.md "$$d/CHANGELOG.md"; \
	rc=0; ./scripts/check-version-reconciled.sh "$$d" "$$REL_VERSION" || rc=$$?; \
	rm -rf "$$d"; \
	test "$$rc" -eq 0 || { echo "ERROR: CHANGELOG.md does not carry $${REL_VERSION#v} as its newest released section. Write the release notes first; this runs the same script the Release Lockstep workflow runs, on a copy, so nothing in the working tree was touched"; exit 1; }
# Everything from here to the push is one shell, so it runs as one transaction.
	@BASE_COMMIT=$$(git rev-parse HEAD); \
	CREATED=""; \
	cleanup() { \
	  for t in $$CREATED; do \
	    git rev-parse -q --verify "refs/tags/$$t" >/dev/null || continue; \
	    git tag -d "$$t" >/dev/null || echo "WARNING: could not delete $$t; remove it by hand before retrying" >&2; \
	  done; \
	  git reset -q --hard "$$BASE_COMMIT" || echo 'WARNING: could not reset to the pre-release commit; check git status before retrying' >&2; \
	}; \
	fail() { \
	  cleanup; \
	  echo "$$1" >&2; \
	  echo '  Nothing was published. Every tag this run created has been removed and the tree is back where it started, so fixing the cause and re-running the target is the whole recovery.' >&2; \
	  exit 1; \
	}; \
	test "$$(git show HEAD:VERSION | tr -d '[:space:]')" = "$${REL_VERSION#v}" || fail "ERROR: HEAD no longer names $$REL_VERSION - refusing to tag"; \
	REL_COMMIT=$$(git rev-parse HEAD); \
	TAGS="$$REL_VERSION"; \
	REFS="refs/tags/$$REL_VERSION"; \
	for s in $$REL_SUBMODULE_TAGS; do \
	  TAGS="$$TAGS $$s/$$REL_VERSION"; \
	  REFS="$$REFS refs/tags/$$s/$$REL_VERSION"; \
	done; \
	for t in $$TAGS; do \
	  CREATED="$$CREATED $$t"; \
	  "$$REL_AGENT_GIT" "$$REL_REPO" tag -s -m "$$t" "$$t" || fail "ERROR: could not create signed tag $$t"; \
	  test "$$(git cat-file -t "$$t")" = tag || fail "ERROR: $$t is a lightweight tag and can carry no signature"; \
	  git cat-file tag "$$t" | grep -q 'BEGIN SSH SIGNATURE' || fail "ERROR: $$t is annotated but UNSIGNED"; \
	  test "$$(git rev-parse "$$t^{commit}")" = "$$REL_COMMIT" || fail "ERROR: $$t does not point at the release commit. This is the lockstep property for THIS release, checked over every discovered module rather than left to an audit that only knows the default one"; \
	done; \
	./scripts/check-tag-lockstep.sh || fail "ERROR: the tags just created are not in lockstep with each other. Nothing was pushed - this is the one moment a skewed release can still be prevented rather than reported (go-qrdb#13)"; \
	if "$$REL_AGENT_GIT" "$$REL_REPO" push --atomic "$$REL_REMOTE" $$REFS; then \
	  echo "Released $$REL_VERSION on $$REL_REMOTE (merged release commit $$REL_COMMIT; annotated signed tags:$$TAGS; atomic push of exactly those tags)"; \
	  exit 0; \
	fi; \
	echo 'WARNING: the push client reported failure. That does not say WHICH outcome occurred, so the remote is being asked what it actually holds before anything is touched.' >&2; \
	PROBE=$$(git ls-remote "$$REL_REMOTE" $$REFS 2>/dev/null) || PROBE='@@unqueryable@@'; \
	if [ "$$PROBE" = '@@unqueryable@@' ]; then \
	  echo "ERROR: the push to $$REL_REMOTE failed AND the remote cannot be queried, so whether this release was published is UNKNOWN. Nothing has been rolled back on purpose: the tags$$TAGS are intact locally, because deleting the only local copy of a release that may already be live and immutable is worse than leaving it. Restore access and compare: git ls-remote $$REL_REMOTE$$REFS" >&2; \
	  exit 1; \
	fi; \
	CHECK=""; \
	for t in $$TAGS; do CHECK="$$CHECK refs/tags/$$t=$$(git rev-parse "refs/tags/$$t")"; done; \
	MATCH=0; TOTAL=0; DETAIL=""; \
	for c in $$CHECK; do \
	  r=$${c%%=*}; want=$${c#*=}; \
	  got=$$(printf '%s\n' "$$PROBE" | awk -v r="$$r" '$$2 == r { print $$1; exit }'); \
	  TOTAL=$$((TOTAL + 1)); \
	  if [ "$$got" = "$$want" ]; then MATCH=$$((MATCH + 1)); DETAIL="$$DETAIL\n    published      $$r"; \
	  elif [ -z "$$got" ]; then DETAIL="$$DETAIL\n    not published  $$r is absent"; \
	  else DETAIL="$$DETAIL\n    not published  $$r still holds $$got, not $$want"; fi; \
	done; \
	if [ "$$MATCH" -eq "$$TOTAL" ]; then \
	  echo "NOTE: the remote holds every intended ref at the expected object, so the release IS published and the client error was in reporting it, not in doing it. Nothing was rolled back." >&2; \
	  echo "Released $$REL_VERSION on $$REL_REMOTE (merged release commit $$REL_COMMIT; annotated signed tags:$$TAGS; the push client errored after the remote had applied every tag)"; \
	  exit 0; \
	fi; \
	if [ "$$MATCH" -eq 0 ]; then \
	  fail "ERROR: the push to $$REL_REMOTE failed and the remote carries none of this release - established by asking it what it holds, not by reading the client's exit code"; \
	fi; \
	printf 'ERROR: the push to %s failed and the remote is in a MIXED state, which --atomic is meant to make impossible. NOTHING HAS BEEN ROLLED BACK: the tags%s are intact locally, because part of this release may already be published and immutable. Reconcile by hand and do not re-run until you have.%b\n' "$$REL_REMOTE" "$$TAGS" "$$DETAIL" >&2; \
	exit 1

deps-latest:
	@GOWORK=off sh -c ' \
	SELF=$$(go list -m); \
	for m in $$(go list -m -f "{{if not .Indirect}}{{.Path}}{{end}}" all 2>/dev/null | grep "^github.com/jeremyhahn/" | grep -vx "$$SELF"); do \
	  case "$$(go list -m -f "{{if .Replace}}{{.Replace.Path}}{{end}}" "$$m" 2>/dev/null)" in .*|/*) continue;; esac; \
	  V=$$(go list -m -versions "$$m" 2>/dev/null | tr " " "\n" | tail -1); \
	  if [ -n "$$V" ] && [ "$$V" != "$$m" ]; then go get "$$m@$$V" || exit 1; fi; \
	done; go mod tidy'
