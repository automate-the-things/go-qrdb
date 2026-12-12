#!/usr/bin/env bash
# ci-base-cache.sh: the ghcr.io BuildKit cache of the devcontainer's
# tree-independent stages, modules and base. The integration image is keyed
# on the whole tree, so every run built those stages again (about 2 to 3.5
# minutes of docker-build); their cache is keyed on their own inputs instead
# (`make -s base-cache-hash`: the stages' Dockerfile text, the files they
# COPY, GO_IMAGE and APK_INDEX_SUM), so a run reads main's cache of the same
# inputs and builds only what changed. A miss builds; nothing is skipped.
#
#   ref            prints ghcr.io/<owner>/<repo>/ci-base-cache:<base-cache-hash>
#   login DIR      writes a docker config in DIR that holds the ghcr.io login
#                  of GHCR_TOKEN (fed on stdin, never on a command line) and
#                  links the caller's buildx, contexts and cli-plugins, so
#                  `DOCKER_CONFIG=DIR docker buildx build` still finds its
#                  builder; the caller removes DIR
#   publish [make args]
#                  a push or dispatch on main alone: exports the two stages'
#                  cache to `ref` (mode=max, from a docker-container builder
#                  of its own), unless ghcr.io already holds that tag
#
# Every pull request and merge queue run only reads (BASE_CACHE_REF and
# BASE_CACHE_CONFIG on the make command line); only main's push writes.
# APK_INDEX_SUM comes from the environment (`make -s apk-index-sum`).
set -euo pipefail

die() { echo "ci-base-cache: $*" >&2; exit 1; }

ref() {
  [ "${GITHUB_SERVER_URL:-}" = https://github.com ] || die "the base cache is on ghcr.io; GITHUB_SERVER_URL is '${GITHUB_SERVER_URL:-}'"
  [ -n "${GITHUB_REPOSITORY:-}" ] || die "GITHUB_REPOSITORY is not set"
  [ -n "${APK_INDEX_SUM:-}" ] || die "APK_INDEX_SUM is not set (make -s apk-index-sum)"
  local h
  h=$(make -s base-cache-hash) || die "make -s base-cache-hash failed"
  [[ $h =~ ^[0-9a-f]{16}$ ]] || die "the base cache hash '$h' is not 16 hex digits"
  printf 'ghcr.io/%s/ci-base-cache:%s\n' "$(printf '%s' "$GITHUB_REPOSITORY" | tr '[:upper:]' '[:lower:]')" "$h"
}

login() {
  local dir=$1 src d
  [ -d "$dir" ] || die "login: $dir is not a directory"
  [ -n "${GHCR_TOKEN:-}" ] || die "GHCR_TOKEN is not set (the job's GITHUB_TOKEN)"
  src=${DOCKER_CONFIG:-$HOME/.docker}
  for d in buildx contexts cli-plugins; do
    if [ -e "$src/$d" ]; then ln -s "$src/$d" "$dir/$d"; fi
  done
  printf '%s' "$GHCR_TOKEN" | DOCKER_CONFIG=$dir docker login ghcr.io -u x-access-token --password-stdin >/dev/null 2>&1 \
    || die "the ghcr.io login failed"
}

case ${1:-} in
  ref)
    ref
    ;;
  login)
    [ $# -eq 2 ] || die "usage: ci-base-cache.sh login DIR"
    login "$2"
    ;;
  publish)
    shift
    [ "${GITHUB_EVENT_NAME:-}" = push ] || [ "${GITHUB_EVENT_NAME:-}" = workflow_dispatch ] \
      || die "publish runs on a push to main or a dispatch on main only"
    [ "${GITHUB_REF:-}" = refs/heads/main ] || die "publish runs on main only"
    r=$(ref)
    cfg=$(mktemp -d)
    builder="qrdb-base-cache-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
    trap 'DOCKER_CONFIG=$cfg docker buildx rm "$builder" >/dev/null 2>&1 || true; rm -f "$cfg/config.json"; find "$cfg" -mindepth 1 -maxdepth 1 -type l -delete; rmdir "$cfg" 2>/dev/null || true' EXIT
    login "$cfg"
    if DOCKER_CONFIG=$cfg docker manifest inspect "$r" >/dev/null 2>&1; then
      echo "ci-base-cache: ghcr.io holds $r; nothing to publish"
      exit 0
    fi
    # The daemon's own builder exports no registry cache; a docker-container
    # builder does.
    DOCKER_CONFIG=$cfg docker buildx create --name "$builder" --driver docker-container >/dev/null \
      || die "docker buildx create failed"
    DOCKER_CONFIG=$cfg BUILDX_BUILDER=$builder make docker-build-base-cache \
      BASE_CACHE_TO="type=registry,ref=$r,mode=max,image-manifest=true,oci-mediatypes=true" "$@" \
      || die "the export of the modules and base stages' cache to $r failed; if the package exists, an organization owner adds this repository with the Write role under the package's Manage Actions access"
    echo "ci-base-cache: published the modules and base stages' cache as $r"
    echo "::notice title=base-cache::$r"
    ;;
  *)
    die "usage: ci-base-cache.sh ref | login DIR | publish [make args]"
    ;;
esac
