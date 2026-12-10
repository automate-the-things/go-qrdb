#!/usr/bin/env bash
# ci-image.sh hands the CI images from the docker-build job to every job that runs a stage in them.
set -euo pipefail

readonly registry=ghcr.io
readonly ref_re='^[^@ ]+@sha256:[0-9a-f]{64}$'
readonly id_re='^sha256:[0-9a-f]{64}$'
readonly image_re='^qrdb-(toolchain|ci-it):[0-9a-f]{16}$'

# shellcheck source=scripts/image-registry.sh
. "$(dirname "${BASH_SOURCE[0]}")/image-registry.sh"

die() {
	echo "::error::ci-image: $*" >&2
	exit 1
}

# check_image refuses $1 unless it is a content-hash tag of the toolchain or
# integration family, the only images the CI hands on.
check_image() {
	[[ $1 =~ $image_re ]] || die "'$1' is not a content-hash tag of qrdb-toolchain or qrdb-ci-it"
}

# image_id prints the ID of the image $1 names on this daemon.
image_id() {
	local id
	id=$(docker image inspect -f '{{.Id}}' "$1" 2>/dev/null) || die "$1 is not on this daemon"
	[[ $id =~ $id_re ]] || die "$1 has no image ID ('$id')"
	printf '%s\n' "$id"
}

# run_suffix prints this run's own tag suffix, <run id>-<run attempt>: no
# other run on a shared daemon writes a tag that carries it.
run_suffix() {
	local s=${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}
	[[ $s =~ ^[A-Za-z0-9][A-Za-z0-9.-]{0,63}$ ]] || die "GITHUB_RUN_ID/GITHUB_RUN_ATTEMPT do not form a tag suffix"
	printf '%s\n' "$s"
}

# run_tag prints the per-run tag of the content-hash tag $1.
run_tag() { printf '%s-run-%s\n' "$1" "$(run_suffix)"; }

# save resolves the content-hash tag to its image ID once, then archives that
# ID and nothing else: the tag is shared by every run with the same build
# inputs, so on a shared daemon another run can move it to other bytes at any
# moment. The archive carries a per-run tag created from the ID; the ID behind
# it is checked again after the save, and only then is the ID printed.
pin() {
	[ $# -eq 2 ] || die "usage: pin <image> <iidfile>"
	local image=$1 iidfile=$2 id rtag got
	producer_lock
	check_image "$image"
	# The ID is the one the build itself wrote (docker build --iidfile), never
	# a lookup of the shared tag: another job on this daemon can retag that
	# between the build and this pin.
	[ -f "$iidfile" ] || die "$iidfile does not exist: pin $image with the ID file its build wrote"
	id=$(tr -d '[:space:]' < "$iidfile")
	[[ $id =~ $id_re ]] || die "$iidfile holds '$id', not an image ID"
	rtag=$(run_tag "$image")
	docker tag "$id" "$rtag" || die "cannot tag $id as $rtag"
	got=$(image_id "$rtag")
	[ "$got" = "$id" ] || die "$rtag names $got after the tag, not $id, the image $image's build wrote"
	echo "==> pinned $image ($id) as $rtag" >&2
	printf '%s\n' "$id"
}

save() {
	[ $# -eq 2 ] || die "usage: save <image> <dir>"
	local image=$1 dir=$2 id rtag got
	producer_lock
	check_image "$image"
	rtag=$(run_tag "$image")
	# The ID comes from the per-run tag pin set at the build, never from the
	# shared tag, which another run on the daemon can move after the build.
	docker image inspect "$rtag" >/dev/null 2>&1 || die "$rtag does not exist: pin $image right after its build"
	id=$(image_id "$rtag")
	mkdir -p "$dir"
	docker save -o "$dir/image.tar" "$rtag" || die "cannot save $rtag"
	got=$(image_id "$rtag")
	[ "$got" = "$id" ] || die "$rtag names $got after the save, not $id, the image $image was pinned to: the archive is refused"
	printf '%s\n' "$id" >"$dir/image.id"
	echo "==> saved $image ($id) as $rtag, $(du -h "$dir/image.tar" | cut -f1)" >&2
	printf '%s\n' "$id"
}

# untag removes the per-run tags save created, at the producer's teardown.
untag() {
	local image
	for image in "$@"; do
		[ -n "$image" ] || continue
		check_image "$image"
		docker rmi "$(run_tag "$image")" >/dev/null 2>&1 || true
	done
}

load() {
	[ $# -eq 3 ] || die "usage: load <dir> <image> <id>"
	local dir=$1 image=$2 want=$3 got out loaded="" l
	producer_lock
	check_image "$image"
	[[ $want =~ $id_re ]] || die "'$want' is not an image ID"
	[ -s "$dir/image.tar" ] || die "$dir/image.tar is missing or empty: the docker-build artifact did not download"
	out=$(docker load -i "$dir/image.tar") || die "cannot load $dir/image.tar"
	printf '%s\n' "$out" >&2
	# The archive carries the producer's per-run tag, which no other run
	# writes, so the ID it names is the archive's own.
	while IFS= read -r l; do
		case $l in "Loaded image: $image-run-"*) loaded=${l#Loaded image: } ;; esac
	done <<<"$out"
	[ -n "$loaded" ] || die "$dir/image.tar carries no per-run tag of $image"
	got=$(image_id "$loaded")
	[ "$got" = "$want" ] || die "$image loaded as $got, not $want, the image docker-build built"
	docker tag "$want" "$image" || die "cannot tag $want as $image"
	rm -f "$dir/image.tar"
	echo "==> $image is $want, the image docker-build built" >&2
	# The verified ID, never the tag, is what the stages run: the tag is
	# shared by every commit with the same build inputs (and two builds of
	# them differ, the base stage runs apk upgrade), so on a shared daemon
	# another job can load different bytes under it after this check. The ID
	# is recorded in the job's own directory, where scripts/in-toolchain-image.sh
	# swaps it in for the tag, and printed for a caller that runs it directly.
	record_id "$image" "$want"
	echo "$want"
}

# The job's record of verified image IDs, one file per tag: CI_IMAGE_IDS, else
# RUNNER_TEMP/ci-image-ids (a runner's own, emptied at each job's start). No
# directory (a local run) records nothing. scripts/in-toolchain-image.sh reads it.
ids_dir() { echo "${CI_IMAGE_IDS:-${RUNNER_TEMP:+$RUNNER_TEMP/ci-image-ids}}"; }

record_id() {
	local dir key
	dir=$(ids_dir)
	[ -n "$dir" ] || return 0
	key=${1//[^A-Za-z0-9._-]/_}
	mkdir -p "$dir" || die "cannot create $dir"
	printf '%s\n' "$2" > "$dir/$key.tmp" || die "cannot record $1's ID in $dir"
	mv -f "$dir/$key.tmp" "$dir/$key" || die "cannot record $1's ID in $dir"
}

# registry_owner prints the repository owner, lowercased, the namespace the
# run's token may write. It names the variable, never its value.
registry_owner() {
	local owner=${GITHUB_REPOSITORY_OWNER:-}
	[ -n "$owner" ] || die "GITHUB_REPOSITORY_OWNER is empty: the push names the namespace from it"
	owner=${owner,,}
	[[ $owner =~ ^[a-z0-9][a-z0-9._-]*$ ]] || die "GITHUB_REPOSITORY_OWNER does not name a registry owner"
	printf '%s\n' "$owner"
}

# check_ref refuses $1 unless it is a digest reference in GHCR under the
# repository owner.
check_ref() {
	[[ $1 =~ $ref_re ]] || die "'$1' is not a digest reference (<registry>/<owner>/<name>@sha256:<64 hex>)"
	local owner
	owner=$(registry_owner)
	case $1 in
	"$registry/$owner/"*) ;;
	*) die "'$1' is not under $registry/$owner, the namespace the run's token writes" ;;
	esac
}

login() {
	local v
	for v in CI_REGISTRY_USER CI_REGISTRY_TOKEN; do
		[ -n "${!v:-}" ] || die "$v is empty: the run's token is not in the step's environment"
	done
	DOCKER_CONFIG=$(mktemp -d)
	export DOCKER_CONFIG
	trap 'rm -rf "$DOCKER_CONFIG"' EXIT
	printf '%s' "$CI_REGISTRY_TOKEN" | docker login "$registry" -u "$CI_REGISTRY_USER" --password-stdin >/dev/null ||
		die "GHCR refused the login: the run's token cannot write $1's packages (does the job grant packages: write?)"
}

push() {
	[ $# -eq 3 ] || die "usage: push <local-image> <name> <id>"
	local image=$1 name=$2 id=$3 owner got
	check_image "$image"
	[[ $id =~ $id_re ]] || die "'$id' is not an image ID"
	[[ $name =~ ^[a-z0-9][a-z0-9._-]*$ ]] || die "image name '$name' is not a registry repository name"
	owner=$(registry_owner)
	local repo=$registry/$owner/$name
	local target=$repo:${image##*:}-main-$(run_suffix)
	local attempts=${CI_REGISTRY_ATTEMPTS:-3} backoff=${CI_REGISTRY_BACKOFF:-10} n=1
	[[ $attempts =~ ^[1-9][0-9]{0,2}$ ]] || die "CI_REGISTRY_ATTEMPTS must be a positive integer (at most 999), the number of push attempts"
	[[ $backoff =~ ^(0|[1-9][0-9]{0,3})$ ]] || die "CI_REGISTRY_BACKOFF must be a non-negative integer of seconds (at most 9999)"
	login "$owner"
	# The pushed tag is created from the ID save recorded and is this run's
	# own: the shared content-hash tag is never pushed, since another run
	# can move it between the save and the push.
	docker tag "$id" "$target" || die "cannot tag $id as $target"
	# Only the push is retried: a refused login is a credential fault.
	until docker push "$target" >&2; do
		[ "$n" -lt "$attempts" ] || die "GHCR refused the push of $target after $attempts attempts"
		echo "ci-image: push of $target failed (attempt $n of $attempts); retrying in $((n * backoff))s" >&2
		sleep $((n * backoff))
		n=$((n + 1))
	done
	got=$(image_id "$target")
	[ "$got" = "$id" ] || die "$target names $got after the push, not $id, the image docker-build saved"
	local digest="" d
	while IFS= read -r d; do
		case $d in "$repo@"*) digest=$d ;; esac
	done < <(docker image inspect -f '{{range .RepoDigests}}{{println .}}{{end}}' "$target")
	[ -n "$digest" ] || die "the push of $target reported no digest"
	check_ref "$digest"
	docker rmi "$target" >/dev/null 2>&1 || true
	printf '%s\n' "$digest"
}

# ci_ref reports whether the reference $1 is one of the CI images: a local
# qrdb-toolchain or qrdb-ci-it tag (content-hash or per-run), or a pushed
# go-qrdb-toolchain or go-qrdb-ci-it tag, or a pool job's pull from the LAN
# CI registry ($CI_REGISTRY/go-qrdb/toolchain-image or .../it-image, under
# whatever registry CI_REGISTRY names), which stays beside the local
# content-hash tag the job adds, or a registry-cache tag the pull-or-build
# path leaves (<registry host[:port]>/qrdb-toolchain or .../qrdb-ci-it).
ci_ref() {
	local repo=${1%:*} host
	case $repo in
	qrdb-toolchain | qrdb-ci-it | */go-qrdb-toolchain | */go-qrdb-ci-it) return 0 ;;
	*/go-qrdb/toolchain-image | */go-qrdb/it-image) return 0 ;;
	esac
	# A registry-cache tag (scripts/image-registry.sh ci_registry_push) is
	# the local name under a registry host[:port]/ prefix: the first path
	# component names a host when it holds a dot or a port, or is localhost.
	case $repo in */*) ;; *) return 1 ;; esac
	host=${repo%%/*}
	case $host in *.* | *:* | localhost) ;; *) return 1 ;; esac
	case ${repo#*/} in
	qrdb-toolchain | qrdb-ci-it) return 0 ;;
	esac
	return 1
}

# epoch prints the seconds since the epoch of the RFC 3339 time $1, 0 when
# docker reports none (the zero time) or it does not parse.
epoch() {
	local t
	t=$(date -d "$1" +%s 2>/dev/null) || t=0
	[ "$t" -gt 0 ] 2>/dev/null || t=0
	printf '%s\n' "$t"
}

# The image lock (#1596) coordinates prune with every job that acquires an
# image on the same daemon. A producer (pin, save, load, and the Makefile's
# docker-build targets, which reuse, pull or build the image and push it)
# holds it shared while it adds a tag or reuses a held image, and refreshes
# the reused image's tag time under it, so the image is younger than any
# prune bound for the rest of the job. prune holds it exclusive from its
# snapshot to its last removal, so no image is acquired between the check
# and the removal. The lock is one file every job on the daemon's host opens.
# CI_IMAGE_LOCK names it. Otherwise, on a self-hosted pool runner it is on the
# host's data array, the one directory the pool's runner containers share
# (scripts/ci-cache-dir.sh: $CI_CACHE_ROOT/gh-runner-cache, else
# $CI_CACHE_ROOT; CI_CACHE_ROOT is set in the runner host's env file, and
# with it unset there is no shared directory, never $RUNNER_TEMP): each runner container has its own temp dir and shares only
# the Docker daemon, so a temp-dir lock there would let prune remove an image
# another runner holds (#1597 Codex round 2). A pool runner with neither has no
# shared lock: lock_file prints nothing, and prune keeps every image. A hosted
# runner or a developer's machine has its own daemon and one temp dir, which is
# the default there.
lock_file() {
	if [ -n "${CI_IMAGE_LOCK:-}" ]; then
		printf '%s\n' "$CI_IMAGE_LOCK"
	elif [ "${GITHUB_ACTIONS:-}" = true ] && [ "${RUNNER_ENVIRONMENT:-}" != github-hosted ]; then
		local root=${CI_CACHE_ROOT:-} d
		[ -n "$root" ] || return 0
		for d in "$root/gh-runner-cache" "$root"; do
			if [ -d "$d" ] && [ -w "$d" ]; then
				printf '%s\n' "$d/qrdb-ci-image.lock"
				return 0
			fi
		done
	else
		printf '%s\n' "${TMPDIR:-/tmp}/qrdb-ci-image.lock"
	fi
}

# lock -s|-x takes the image lock on fd 9 until the process exits, waiting
# at most CI_IMAGE_LOCK_WAIT seconds (default 600). It returns 1 when the
# wait runs out; without flock(1) or a host-shared lock file it returns 2 and
# holds nothing. It polls
# flock -n rather than calling flock -w: the toolchain image's BusyBox flock
# knows only -s -x -u -n. A flock that fails rather than finds the lock busy
# (it prints why; a busy -n prints nothing) is an error, never a timeout.
lock() {
	local f err rc wait=${CI_IMAGE_LOCK_WAIT:-600} deadline
	[[ $wait =~ ^(0|[1-9][0-9]{0,4})$ ]] || die "CI_IMAGE_LOCK_WAIT must be a whole number of seconds (at most 99999)"
	command -v flock >/dev/null 2>&1 || return 2
	f=$(lock_file)
	[ -n "$f" ] || return 2
	exec 9>>"$f" || die "cannot open the image lock $f"
	deadline=$((SECONDS + wait))
	while :; do
		rc=0
		err=$(flock "$1" -n 9 2>&1 >/dev/null) || rc=$?
		[ "$rc" -ne 0 ] || return 0
		[ -z "$err" ] || die "flock(1) cannot take the image lock $f (exit $rc): $err"
		[ "$SECONDS" -lt "$deadline" ] || return 1
		sleep 0.2 2>/dev/null || sleep 1
	done
}

# producer_lock holds the image lock shared for a producer step; a producer
# never runs unprotected past a prune that still holds it.
producer_lock() {
	local rc=0
	lock -s || rc=$?
	case $rc in
	0 | 2) ;;
	*) die "the image lock $(lock_file) is still held exclusive (a prune) after ${CI_IMAGE_LOCK_WAIT:-600}s" ;;
	esac
}

# prune is the self-hosted retention of the CI images. A pool daemon outlives
# every job, and each commit's integration image has its own tag, so without
# it the images accumulate. It removes each image whose every tag is a CI
# image tag and which was neither built nor tagged (a build, a load or a save
# tags it) in the last <hours> (default 24), skipping every image a running
# container uses. It removes the image by the immutable ID it checked, never
# by a tag: another job can move a shared content-hash tag to a fresh image
# between the check and the removal, and that image must survive. The
# daemon refuses an image a container holds, and prune leaves it. A
# digest-only reference (a pull by digest, listed as <repository>:<none>)
# of a CI repository is no tag to untag and never counts as one added since
# the check; it only makes the removal by ID need --force. Run-unique tags (per-run, pushed) and all but one content-hash
# tag are untagged by name first, each checked to still name the image, so
# a tag the daemon counts never keeps an expired image. An image that also
# carries a tag of any other image family is not touched. All of it runs under
# the image lock held exclusive (see lock_file): while a job holds it shared,
# prune removes nothing.
prune() {
	[ $# -le 1 ] || die "usage: prune [hours]"
	local hours=${1:-24} now cutoff running="" c id ref r t created tagged newest added
	local -a hashed=() force=()
	local -A refs=() foreign=() digests=()
	[[ $hours =~ ^[1-9][0-9]{0,3}$ ]] || die "prune bound '$hours' is not a whole number of hours (1-9999)"
	# Exclusive, or nothing at all: a job acquiring or reusing an image
	# holds the lock shared, and an image it reuses may be past the bound
	# until it refreshes the tag time under that lock.
	if [ -z "$(lock_file)" ]; then
		echo "==> prune: kept every image, this pool runner has no host-shared image lock (set CI_IMAGE_LOCK to a file every runner on the daemon's host opens)" >&2
		return 0
	fi
	local lrc=0
	lock -x || lrc=$?
	case $lrc in
	0) ;;
	2)
		echo "==> prune: kept every image, flock(1) is missing, so a concurrent job's image cannot be told apart" >&2
		return 0 ;;
	*)
		echo "==> prune: kept every image, another job holds the image lock $(lock_file) (acquiring or reusing an image)" >&2
		return 0 ;;
	esac
	now=$(date +%s)
	cutoff=$((now - hours * 3600))
	while IFS= read -r c; do
		[ -n "$c" ] || continue
		running+=" $(docker inspect -f '{{.Image}}' "$c" 2>/dev/null || true)"
	done < <(docker ps -q --no-trunc)
	while read -r id ref; do
		[[ $id =~ $id_re ]] || continue
		# A digest-only reference (a pull by digest) is listed with the
		# tag <none>: it is no tag to untag, but it counts as the
		# repository's, and it names the ID for the daemon's removal.
		case $ref in *:'<none>')
			if ci_ref "$ref"; then
				digests[$id]=1
			else
				foreign[$id]=1
			fi
			continue ;;
		esac
		if ci_ref "$ref"; then
			refs[$id]+=" $ref"
		else
			foreign[$id]=1
		fi
	done < <(docker image ls --no-trunc --format '{{.ID}} {{.Repository}}:{{.Tag}}')
	for id in "${!refs[@]}"; do
		ref=${refs[$id]# }
		if [ -n "${foreign[$id]:-}" ]; then
			echo "==> prune: kept $ref ($id), it also carries a tag that is not a CI image's" >&2
			continue
		fi
		case " $running " in *" $id "*)
			echo "==> prune: kept $ref, a running container uses it" >&2
			continue ;;
		esac
		t=$(docker image inspect -f '{{.Created}} {{.Metadata.LastTagTime}}' "$id" 2>/dev/null) || continue
		created=$(epoch "${t%% *}")
		tagged=$(epoch "${t#* }")
		newest=$((created > tagged ? created : tagged))
		[ "$newest" -lt "$cutoff" ] || continue
		# The daemon refuses a removal by ID while more than one tag names
		# the image, and load leaves the archive's per-run tag beside the
		# content-hash tag. Every reference but a content-hash tag carries
		# its run's suffix, so no other run moves it: each is untagged by
		# name once it is checked to still name this image.
		hashed=()
		for r in $ref; do
			if [[ $r =~ $image_re ]]; then
				hashed+=("$r")
				continue
			fi
			[ "$(docker image inspect -f '{{.Id}}' "$r" 2>/dev/null)" = "$id" ] || continue
			docker rmi "$r" >/dev/null 2>&1 || true
		done
		# A content-hash tag is shared: another job can move it to a fresh
		# image at any moment, so none is ever removed by name (a check
		# just before cannot hold until the removal). Several name one image
		# when TOOLCHAIN_TAG changes but Docker reuses the ID, and the daemon
		# refuses a plain removal by ID for them; --force then untags only
		# the references that name this ID at removal time, so a tag moved
		# to a fresh image keeps it. A running container was ruled out above.
		# A tag added to this ID since the snapshot (a producer that does
		# not take the lock, or a developer) means the image is wanted:
		# it is kept, and --force never untags a reference it did not check.
		added=""
		while read -r c r; do
			[ "$c" = "$id" ] || continue
			# As in the snapshot: a digest-only reference is no tag added.
			case $r in *:'<none>') continue ;; esac
			case " $ref " in *" $r "*) ;; *) added+=" $r" ;; esac
		done < <(docker image ls --no-trunc --format '{{.ID}} {{.Repository}}:{{.Tag}}')
		if [ -n "$added" ]; then
			echo "==> prune: kept $ref ($id), it was tagged$added since the check" >&2
			continue
		fi
		force=()
		# The daemon also refuses it while a repo digest of another
		# repository names the image.
		[ "${#hashed[@]}" -le 1 ] && [ -z "${digests[$id]:-}" ] || force=(--force)
		if docker image rm "${force[@]}" "$id" >/dev/null 2>&1 || ! docker image inspect "$id" >/dev/null 2>&1; then
			echo "==> prune: removed $ref ($id)" >&2
		else
			echo "==> prune: kept $ref ($id), the daemon refused its removal" >&2
		fi
	done
}

# key <dockerfile> <target> [NAME=value ...] prints the content key of one
# target of a Dockerfile built with the work tree's top level as its context
# (#2177): a sha256 over the Dockerfile, the build args given, the .dockerignore,
# every external image the target's stage closure starts from or copies or
# mounts from -- each must be pinned by digest -- and every file a COPY or ADD
# of that closure reads from the context (path, exec bit, content or symlink
# target; tracked and untracked files, ignored ones excepted). Any change to
# one of these changes the key. An instruction whose inputs cannot be named
# that way (a heredoc, a variable or URL source, a bind of the context) is
# refused rather than left out of the key.
key() {
	[ $# -ge 2 ] || die "usage: key <dockerfile> <target> [NAME=value ...]"
	local dockerfile=$1 target=$2 top a
	shift 2
	[ -f "$dockerfile" ] || die "no Dockerfile at '$dockerfile'"
	top=$(git rev-parse --show-toplevel 2>/dev/null) || die "key runs inside a git work tree: its top level is the build context"
	dockerfile=$(cd "$(dirname "$dockerfile")" && pwd -P)/$(basename "$dockerfile")
	cd "$top" || die "cannot enter $top"
	local -A args=() globals=()
	local -a arglines=()
	for a in "$@"; do
		[[ $a =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || die "build arg '$a' is not NAME=value"
		args[${a%%=*}]=${a#*=}
		arglines+=("arg $a")
	done
	# The Dockerfile as instructions: comments dropped, continuations joined.
	local -a insts=()
	local line cur="" cont=""
	while IFS= read -r line || [ -n "$line" ]; do
		line=${line%$'\r'}
		if [[ -z $cur && $line =~ ^[[:space:]]*#[[:space:]]*escape[[:space:]]*= ]]; then
			die "$dockerfile sets an escape directive; key reads only the default escape"
		fi
		[[ $line =~ ^[[:space:]]*# ]] && continue
		if [[ $line =~ ^(.*)\\[[:space:]]*$ ]]; then
			cur+="${BASH_REMATCH[1]} "
			cont=1
			continue
		fi
		[ -n "$cont" ] || [ -n "${line//[[:space:]]/}" ] || continue
		insts+=("$cur$line")
		cur="" cont=""
	done < "$dockerfile"
	[ -z "$cont" ] || insts+=("$cur")
	# subst replaces $NAME and ${NAME} by the global ARG values.
	subst() {
		local s=$1 out="" n
		while [[ $s =~ ^([^\$]*)\$(\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))(.*)$ ]]; do
			n=${BASH_REMATCH[3]:-${BASH_REMATCH[4]}}
			[ -n "${globals[$n]+set}" ] || die "'$1' names \$$n, which is no global ARG"
			out+=${BASH_REMATCH[1]}${globals[$n]}
			s=${BASH_REMATCH[5]}
		done
		[[ $s != *\$* ]] || die "'$1' holds a \$ that key cannot expand"
		printf '%s' "$out$s"
	}
	local -a st_name=() st_deps=() st_ext=() st_src=()
	local -A st_index=()
	local inst kw i=-1 w ref from v
	local -a words
	# stage_or_ext records a --from or FROM reference of stage i: a stage
	# name or index is a dependency, anything else an external image.
	stage_or_ext() {
		local r=$1 lr
		lr=$(printf '%s' "$r" | tr '[:upper:]' '[:lower:]')
		if [ -n "${st_index[$lr]+set}" ]; then
			st_deps[i]+=" ${st_index[$lr]}"
		elif [[ $r =~ ^[0-9]+$ ]]; then
			[ "$r" -lt "$i" ] || die "stage $i refers to stage $r, which does not precede it"
			st_deps[i]+=" $r"
		elif [ "$lr" != scratch ]; then
			# Checked only once the target's closure is known: a stage
			# the target never reaches may start from anything.
			st_ext[i]+="$r"$'\n'
		fi
	}
	for inst in "${insts[@]}"; do
		read -ra words <<<"$inst"
		[ ${#words[@]} -gt 0 ] || continue
		kw=$(printf '%s' "${words[0]}" | tr '[:lower:]' '[:upper:]')
		words=("${words[@]:1}")
		case $kw in
		ARG)
			[ "$i" -ge 0 ] && continue
			for w in "${words[@]}"; do
				v=${w#*=}
				[ "$v" != "$w" ] || v=""
				v=${v#\"}
				v=${v%\"}
				if [ -n "${args[${w%%=*}]+set}" ]; then v=${args[${w%%=*}]}; fi
				globals[${w%%=*}]=$v
			done
			;;
		FROM)
			i=$((i + 1))
			st_deps[i]="" st_ext[i]="" st_src[i]=""
			while [[ ${words[0]:-} == --* ]]; do words=("${words[@]:1}"); done
			[ ${#words[@]} -ge 1 ] || die "FROM with no image: $inst"
			ref=$(subst "${words[0]}")
			stage_or_ext "${ref:-<unset>}"
			st_name[i]=""
			if [ ${#words[@]} -ge 3 ]; then
				st_name[i]=$(printf '%s' "${words[2]}" | tr '[:upper:]' '[:lower:]')
				st_index[${st_name[i]}]=$i
			fi
			;;
		COPY | ADD)
			[ "$i" -ge 0 ] || die "$kw before any FROM"
			from=""
			while [[ ${words[0]:-} == --* ]]; do
				case ${words[0]} in --from=*) from=${words[0]#--from=} ;; esac
				words=("${words[@]:1}")
			done
			if [ -n "$from" ]; then
				stage_or_ext "$(subst "$from")"
				continue
			fi
			[[ ${words[0]:-} != \[* ]] || die "$kw in JSON form is not read by key: $inst"
			[[ $inst != *'<<'* ]] || die "$kw with a heredoc is not read by key: $inst"
			[ ${#words[@]} -ge 2 ] || die "$kw with no source: $inst"
			for w in "${words[@]:0:${#words[@]}-1}"; do
				[[ $w != *\$* ]] || die "$kw source '$w' holds a variable: key cannot name its files"
				[[ $w != *://* && $w != git@* ]] || die "$kw source '$w' is remote: its content is not in the key"
				st_src[i]+="$w"$'\n'
			done
			;;
		RUN)
			[ "$i" -ge 0 ] || die "RUN before any FROM"
			for w in "${words[@]}"; do
				if [[ $w != --* ]]; then
					break
				elif [[ $w != --mount=* ]]; then
					continue
				fi
				case ,${w#--mount=}, in
				*,from=*)
					from=,${w#--mount=},
					from=${from#*,from=}
					stage_or_ext "$(subst "${from%%,*}")"
					;;
				*,type=secret,* | *,type=ssh,* | *,type=tmpfs,* | *,type=cache,*) ;;
				*) die "'$w' binds the build context: key cannot name its files" ;;
				esac
			done
			;;
		ONBUILD) die "ONBUILD is not read by key: $inst" ;;
		esac
	done
	local t=${st_index[$(printf '%s' "$target" | tr '[:upper:]' '[:lower:]')]:-}
	[ -n "$t" ] || die "$dockerfile has no stage '$target'"
	# The stage closure of the target.
	local -A seen=()
	local -a todo=("$t") closure=()
	local s d
	while [ ${#todo[@]} -gt 0 ]; do
		s=${todo[0]}
		todo=("${todo[@]:1}")
		[ -z "${seen[$s]:-}" ] || continue
		seen[$s]=1
		closure+=("$s")
		for d in ${st_deps[s]}; do todo+=("$d"); done
	done
	local -a srcs=() exts=()
	for s in "${closure[@]}"; do
		while IFS= read -r w; do
			[ -n "$w" ] || continue
			[ "$w" != "<unset>" ] || die "stage ${st_name[s]:-$s} starts from an empty image: a build arg is missing"
			[[ $w =~ @sha256:[0-9a-f]{64}$ ]] || die "'$w' is not pinned by digest: its content is not in the key"
			exts+=("base $w")
		done <<<"${st_ext[s]}"
		while IFS= read -r w; do [ -z "$w" ] || srcs+=("${w#./}"); done <<<"${st_src[s]}"
	done
	local ignore=none
	[ ! -f .dockerignore ] || ignore=$(sha256sum <.dockerignore | cut -d' ' -f1)
	{
		printf 'ci-image key v1\ntarget %s\n' "$target"
		printf 'dockerfile %s\n' "$(sha256sum <"$dockerfile" | cut -d' ' -f1)"
		printf 'dockerignore %s\n' "$ignore"
		[ ${#arglines[@]} -eq 0 ] || printf '%s\n' "${arglines[@]}" | LC_ALL=C sort
		[ ${#exts[@]} -eq 0 ] || printf '%s\n' "${exts[@]}" | LC_ALL=C sort -u
		if [ ${#srcs[@]} -gt 0 ]; then
			local f
			while IFS= read -r -d '' f; do
				if [ -L "$f" ]; then
					printf 'link %s -> %s\n' "$f" "$(readlink "$f")"
				elif [ -f "$f" ]; then
					if [ -x "$f" ]; then printf 'exec %s\n' "$f"; else printf 'file %s\n' "$f"; fi
				else
					printf 'gone %s\n' "$f"
				fi
			done < <(git ls-files -z -c -o --exclude-standard -- "${srcs[@]}" | LC_ALL=C sort -zu)
			git ls-files -z -c -o --exclude-standard -- "${srcs[@]}" | LC_ALL=C sort -zu |
				while IFS= read -r -d '' f; do
					if [ -f "$f" ] && [ ! -L "$f" ]; then printf '%s\0' "$f"; fi
				done |
				xargs -0 -r sha256sum --
		fi
	} | sha256sum | cut -d' ' -f1
}

# ghcr_ref <name> <key> prints the GHCR tag a content key is published under.
# Only runs on main or in the merge queue publish it (ghcr-publish), and the
# "-main" suffix names that: a pull request's run never writes it.
ghcr_ref() {
	[[ $1 =~ ^[a-z0-9][a-z0-9._-]*$ ]] || die "image name '$1' is not a registry repository name"
	[[ $2 =~ ^[0-9a-f]{64}$ ]] || die "'$2' is not a content key"
	printf '%s/%s/%s:%s-main\n' "$registry" "$(registry_owner)" "$1" "$2"
}

# ghcr-pull <local-image> <name> <key>: on a hit the image published under the
# key is pulled and tagged <local-image>, as if this daemon had built it, and
# its digest printed; a miss returns 1 and changes nothing, so the caller
# builds as it always has. No credentials (a fork's run) is a miss.
ghcr_pull() {
	[ $# -eq 3 ] || die "usage: ghcr-pull <local-image> <name> <key>"
	local image=$1 name=$2 k=$3 src out digest="" id l
	check_image "$image"
	src=$(ghcr_ref "$name" "$k")
	if docker image inspect -f '{{.Id}}' "$image" >/dev/null 2>&1; then
		echo "ci-image: $image is already on this daemon" >&2
		return 0
	fi
	if [ -z "${CI_REGISTRY_USER:-}" ] || [ -z "${CI_REGISTRY_TOKEN:-}" ]; then
		echo "ci-image: no registry credentials in this run; $image is built" >&2
		return 1
	fi
	DOCKER_CONFIG=$(mktemp -d)
	export DOCKER_CONFIG
	trap 'rm -rf "$DOCKER_CONFIG"' EXIT
	if ! printf '%s' "$CI_REGISTRY_TOKEN" | docker login "$registry" -u "$CI_REGISTRY_USER" --password-stdin >/dev/null; then
		echo "ci-image: GHCR refused the login; $image is built" >&2
		return 1
	fi
	if ! out=$(timeout -k 10 "$(ci_registry_timeout)" docker pull "$src"); then
		echo "ci-image: $src is not published (or the pull failed); $image is built" >&2
		return 1
	fi
	while IFS= read -r l; do
		case $l in "Digest: sha256:"*) digest=${l#Digest: } ;; esac
	done <<<"$out"
	if ! [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || ! id=$(docker image inspect -f '{{.Id}}' "$src" 2>/dev/null) || ! [[ $id =~ $id_re ]]; then
		echo "ci-image: the pull of $src reported no digest or image; $image is built" >&2
		docker rmi "$src" >/dev/null 2>&1 || true
		return 1
	fi
	check_ref "${src%:*}@$digest"
	docker tag "$id" "$image" || die "cannot tag $id as $image"
	docker rmi "$src" >/dev/null 2>&1 || true
	echo "ci-image: $image pulled from $src ($digest)" >&2
	printf '%s\n' "${src%:*}@$digest"
}

# ghcr-publish <local-image> <name> <key> <id> pushes the image docker-build
# built and saved (<id>) under its content key, then prints its digest. Only
# a merge-queue run or a push to main publishes: the tag every later run
# trusts is never written by a pull request's run.
ghcr_publish() {
	[ $# -eq 4 ] || die "usage: ghcr-publish <local-image> <name> <key> <id>"
	local image=$1 name=$2 k=$3 id=$4 target got
	case ${GITHUB_EVENT_NAME:-}:${GITHUB_REF:-} in
	merge_group:* | push:refs/heads/main) ;;
	*) die "only a merge-queue run or a push to main publishes a content key, not ${GITHUB_EVENT_NAME:-an unnamed event} on ${GITHUB_REF:-no ref}" ;;
	esac
	check_image "$image"
	[[ $id =~ $id_re ]] || die "'$id' is not an image ID"
	target=$(ghcr_ref "$name" "$k")
	local attempts=${CI_REGISTRY_ATTEMPTS:-3} backoff=${CI_REGISTRY_BACKOFF:-10} n=1
	[[ $attempts =~ ^[1-9][0-9]{0,2}$ ]] || die "CI_REGISTRY_ATTEMPTS must be a positive integer (at most 999), the number of push attempts"
	[[ $backoff =~ ^(0|[1-9][0-9]{0,3})$ ]] || die "CI_REGISTRY_BACKOFF must be a non-negative integer of seconds (at most 9999)"
	login "$(registry_owner)"
	docker tag "$id" "$target" || die "cannot tag $id as $target"
	until docker push "$target" >&2; do
		[ "$n" -lt "$attempts" ] || die "GHCR refused the push of $target after $attempts attempts"
		echo "ci-image: push of $target failed (attempt $n of $attempts); retrying in $((n * backoff))s" >&2
		sleep $((n * backoff))
		n=$((n + 1))
	done
	got=$(image_id "$target")
	[ "$got" = "$id" ] || die "$target names $got after the push, not $id, the image docker-build saved"
	docker rmi "$target" >/dev/null 2>&1 || true
	printf '%s\n' "$target"
}

main() {
	[ $# -ge 1 ] || die "usage: ci-image.sh pin|save|load|push|key|ghcr-pull|ghcr-publish|untag|prune|check-ref|registry-pull|registry-push ..."
	local cmd=$1
	shift
	case $cmd in
	pin) pin "$@" ;;
	save) save "$@" ;;
	load) load "$@" ;;
	push) push "$@" ;;
	key) key "$@" ;;
	ghcr-pull) ghcr_pull "$@" ;;
	ghcr-publish) ghcr_publish "$@" ;;
	untag) untag "$@" ;;
	prune) prune "$@" ;;
	lock-file)
		[ $# -eq 0 ] || die "usage: lock-file"
		lock_file
		;;
	registry-pull | registry-push)
		# registry-push --unrecorded <image>: the image is already held (built
		# or pulled earlier), so it is published again only when no usable
		# digest record names it -- an earlier push that failed is retried
		# and its record written. Never fails the caller either.
		local unrecorded=""
		if [ "$cmd" = registry-push ] && [ "${1:-}" = --unrecorded ]; then
			unrecorded=1
			shift
		fi
		[ $# -eq 1 ] || die "usage: $cmd [--unrecorded] <image>"
		# Unset, nothing at all: the caller builds as it always has. An
		# image that is not a CI content-hash tag (a developer's own tag) is
		# never pulled or pushed, and a push never fails the build.
		[ -n "${CI_IMAGE_REGISTRY:-}" ] || { [ "$cmd" = registry-push ]; return; }
		if ! [[ $1 =~ $image_re ]]; then
			echo "ci-image: '$1' is not a content-hash tag of qrdb-toolchain or qrdb-ci-it; the CI image registry is skipped" >&2
			[ "$cmd" = registry-push ]
			return
		fi
		if [ "$cmd" = registry-pull ]; then
			ci_registry_pull "$1"
		elif [ -z "$unrecorded" ]; then
			ci_registry_push "$1"
		elif [ -n "${CI_IMAGE_DIGEST_DIR:-}" ] && ! ci_registry_recorded "$1" >/dev/null; then
			# Without CI_IMAGE_DIGEST_DIR nothing could be recorded, and no
			# pull trusts an unrecorded image: a retry would only push again.
			ci_registry_push "$1" "held, unrecorded"
		fi
		;;
	check-ref)
		[ $# -ge 1 ] || die "usage: check-ref <ref>..."
		local r
		for r in "$@"; do check_ref "$r"; done
		;;
	*) die "unknown command '$cmd'" ;;
	esac
}

main "$@"
