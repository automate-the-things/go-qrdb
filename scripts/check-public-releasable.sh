#!/bin/sh
#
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
#
# check-public-releasable.sh: no tracked file names a private host, address or home path.

set -eu

cd "${1:-.}"

if ! top=$(git rev-parse --show-toplevel 2>/dev/null); then
	echo "FAIL: $(pwd) is not inside a git work tree." >&2
	echo "This check scans what git tracks; with no index there is nothing it" >&2
	echo "may call clean." >&2
	exit 1
fi
cd "$top"

# LOAD THE CONTENT PATTERNS, before anything is enumerated, and fail closed.
HANDBOOK_PATTERNS="$top/../handbook/software/conventions/public-release-patterns"
XDG_PATTERNS="${XDG_CONFIG_HOME:-${HOME:-/nonexistent}/.config}/go-qrdb/public-release-patterns"
if [ -n "${PUBLIC_RELEASE_PATTERNS_FILE:-}" ]; then
	patterns_file="$PUBLIC_RELEASE_PATTERNS_FILE"
	patterns_origin="PUBLIC_RELEASE_PATTERNS_FILE"
elif [ -f "$HANDBOOK_PATTERNS" ]; then
	patterns_file="$HANDBOOK_PATTERNS"
	patterns_origin="the handbook checkout"
else
	patterns_file="$XDG_PATTERNS"
	patterns_origin="XDG_CONFIG_HOME"
fi
if [ ! -f "$patterns_file" ] || [ ! -r "$patterns_file" ]; then
	echo "FAIL: no fleet pattern file. This gate loads the private fleet's values at" >&2
	echo "run time and none of these is a readable file:" >&2
	echo "  \$PUBLIC_RELEASE_PATTERNS_FILE  ${PUBLIC_RELEASE_PATTERNS_FILE:-(unset)}" >&2
	echo "  handbook checkout             $HANDBOOK_PATTERNS" >&2
	echo "  XDG config                    $XDG_PATTERNS" >&2
	echo "A scan with no rules checks nothing, so this is a failure, not a pass." >&2
	echo "docs/release/user.md says where the file comes from." >&2
	exit 1
fi

pattern_dir=$(mktemp -d)
trap 'rm -rf "$pattern_dir"' EXIT INT TERM
for c in lab-address lab-host owner-path; do
	: > "$pattern_dir/$c"
	: > "$pattern_dir/$c.i"
done
lineno=0
while IFS= read -r line || [ -n "$line" ]; do
	lineno=$((lineno + 1))
	case "$line" in
	'' | '#'*) continue ;;
	esac
	key=${line%%[[:space:]]*}
	regex=$(printf '%s' "${line#"$key"}" | sed 's/^[[:space:]]*//')
	case "$key" in
	lab-address | lab-host | owner-path) dest="$pattern_dir/$key" ;;
	lab-address/i | lab-host/i | owner-path/i) dest="$pattern_dir/${key%/i}.i" ;;
	*)
		echo "FAIL: ${patterns_file}:${lineno}: unknown class '${key}'; want lab-address, lab-host or owner-path, optionally with /i." >&2
		exit 1
		;;
	esac
	if [ -z "$regex" ]; then
		echo "FAIL: ${patterns_file}:${lineno}: class '${key}' has no pattern." >&2
		exit 1
	fi
	rc=0
	printf '' | grep -E -e "$regex" >/dev/null 2>&1 || rc=$?
	if [ "$rc" -gt 1 ]; then
		echo "FAIL: ${patterns_file}:${lineno}: the pattern does not compile as a POSIX ERE." >&2
		exit 1
	fi
	printf '%s\n' "$regex" >> "$dest"
done < "$patterns_file"
pattern_count=0
for c in lab-address lab-host owner-path; do
	n=$(cat "$pattern_dir/$c" "$pattern_dir/$c.i" | wc -l)
	if [ "$n" -eq 0 ]; then
		echo "FAIL: ${patterns_file} declares no ${c} rule. A class with no rules is a" >&2
		echo "class this gate cannot check, so the file is refused as incomplete." >&2
		exit 1
	fi
	pattern_count=$((pattern_count + n))
done

# Tracked paths that are per-machine state or local credentials: agent and
# editor state, and any `.env` or `.env.<suffix>`. The one exception, a
# documented template, is ENV_TEMPLATE.
INTERNAL_ARTEFACT='^\.serena/|^\.claude/|(^|/)\.env(\..+)?$'
ENV_TEMPLATE='(^|/)\.env\.example$'

# Tracked executables that are tracked deliberately: exact repository-relative
# paths, one per line, each preceded by a `#` line giving the reason. A path
# here is exempt from the executable class only; its content is still scanned.
# There are none: nothing this repository builds or tests needs a committed
# binary.
EXECUTABLE_EXEMPT='
'

# A waiver: the marker, a colon, and at least one non-blank character.
WAIVER='public-release-ok:[[:space:]]*[^[:space:]]'

list="$pattern_dir/list"
hits="$pattern_dir/hits"
found="$pattern_dir/found"
errs="$pattern_dir/errs"
links="$pattern_dir/links"
: > "$found"
: > "$links"

# ENUMERATE ONCE, NUL-delimited, and fail if git cannot.
if ! git ls-files -z > "$list" 2> "$errs"; then
	echo "FAIL: git ls-files failed." >&2
	sed 's/^/  /' "$errs" >&2
	exit 1
fi

# A path containing a newline cannot be accounted for below, where every
# per-file count is one line. Refuse it rather than guess.
if [ "$(tr -dc '\000' < "$list" | wc -c)" -ne "$(tr '\000' '\n' < "$list" | wc -l)" ]; then
	echo "FAIL: a tracked path contains a newline. Rename it; this check cannot" >&2
	echo "account for it and will not pretend to." >&2
	exit 1
fi

enumerated=$(tr -dc '\000' < "$list" | wc -c)

# THE DISCOVERY FLOOR. Every other assertion here is about what the scan found,
# and an empty or truncated enumeration finds nothing. This script is itself a
# tracked file, so a listing that does not contain it did not list the tree.
if ! tr '\000' '\n' < "$list" | grep -qx 'scripts/check-public-releasable.sh'; then
	echo "FAIL: the tracked-file listing does not contain this script" >&2
	echo "(scripts/check-public-releasable.sh), so it is not a listing of this" >&2
	echo "repository. ${enumerated} path(s) were listed." >&2
	exit 1
fi

# CLASSIFY every tracked path: a symlink publishes as its link value; a regular
# file with content is what git grep must read; an empty file has nothing to
# match; a path missing from the working tree is a pending deletion.
#
# The loop runs under xargs -0 so every path arrives verbatim, whatever it
# contains. Its output is one tag per path plus the link values. A regular file
# also has its leading bytes read for the executable class: its path goes to
# $EXEC_OUT when they are an executable's, and a header od cannot read is a
# "U" tag -- an unknown, which fails below.
execs="$pattern_dir/execs"
: > "$execs"
# shellcheck disable=SC2016 # the inner script expands its own variables
counts=$(EXEC_OUT="$execs" xargs -0 sh -c '
	# hexat <file> <offset> <count>: <count> bytes at <offset> as lower-case
	# hex with no separators; fewer when the file is shorter.
	# od runs alone, so its own exit status decides, and its space-separated
	# bytes are joined by word splitting rather than another process: this
	# runs once for every tracked file.
	hexat() {
		hex=$(od -An -v -tx1 -j "$2" -N "$3" -- "$1") || return 1
		# shellcheck disable=SC2086 # splitting into bytes is the point
		set -- $hex
		hex=""
		for b do hex="$hex$b"; done
	}
	# le32at <file> <offset>: the little-endian 32-bit value there, in $le32.
	le32at() {
		le=$(od -An -v -tx1 -j "$2" -N 4 -- "$1") || return 1
		# shellcheck disable=SC2086 # the four bytes, least significant first
		set -- $le
		[ "$#" -eq 4 ] || return 1
		le32=$((0x$4$3$2$1))
	}
	for f do
		if [ -L "$f" ]; then
			printf "L\n"
			printf "%s:0:%s\n" "$f" "$(readlink -- "$f")" >> "$0"
		elif [ -f "$f" ] && [ -s "$f" ]; then
			printf "R\n"
			if ! hexat "$f" 0 8; then
				printf "U %s\n" "$f"
				continue
			fi
			head=$hex
			exe=no
			case "$head" in
			7f454c46*) exe=yes ;;
			feedface* | feedfacf* | cefaedfe* | cffaedfe*) exe=yes ;;
			cafebabe* | cafebabf*)
				# Fat Mach-O: a big-endian architecture count follows. A
				# Java class file has its version there, 45 or more.
				if [ "${#head}" -eq 16 ]; then
					nfat=$((0x${head#????????}))
					if [ "$nfat" -ge 1 ] && [ "$nfat" -le 19 ]; then
						exe=yes
					fi
				fi
				;;
			4d5a*)
				# PE: e_lfanew, little-endian at 0x3c, must point inside
				# the file at the PE signature.
				size=$(wc -c < "$f") || { printf "U %s\n" "$f"; continue; }
				size=$((size))
				if [ "$size" -ge 64 ]; then
					le32at "$f" 60 || { printf "U %s\n" "$f"; continue; }
					off=$le32
					if [ "$off" -ge 64 ] && [ $((off + 4)) -le "$size" ]; then
						hexat "$f" "$off" 4 || { printf "U %s\n" "$f"; continue; }
						[ "$hex" = "50450000" ] && exe=yes
					fi
				fi
				;;
			esac
			if [ "$exe" = yes ]; then
				printf "%s\n" "$f" >> "$EXEC_OUT"
			fi
		elif [ -f "$f" ]; then
			printf "E\n"
		elif [ ! -e "$f" ]; then
			printf "M\n"
		else
			printf "X %s\n" "$f"
		fi
	done
' "$links" < "$list") || {
	echo "FAIL: could not classify the tracked paths." >&2
	exit 1
}
regular=$(printf '%s\n' "$counts" | grep -c '^R$' || true)
symlinks=$(printf '%s\n' "$counts" | grep -c '^L$' || true)
empty=$(printf '%s\n' "$counts" | grep -c '^E$' || true)
missing=$(printf '%s\n' "$counts" | grep -c '^M$' || true)
if printf '%s\n' "$counts" | grep -q '^X '; then
	echo "FAIL: tracked path(s) that are neither a file nor a symlink:" >&2
	printf '%s\n' "$counts" | sed -n 's/^X /  /p' >&2
	exit 1
fi
if printf '%s\n' "$counts" | grep -q '^U '; then
	echo "FAIL: could not read the leading bytes of tracked file(s), so whether" >&2
	echo "they are executables is unknown:" >&2
	printf '%s\n' "$counts" | sed -n 's/^U /  /p' >&2
	exit 1
fi

# ACCOUNTING: git grep must have READ every regular, non-empty tracked file.
# `-c ''` prints one line per file it read, and a file it skipped -- for any
# reason, including one nobody here has thought of -- becomes a mismatch rather
# than a silence that reads as clean. `-a` because a binary-classified file
# publishes a fleet value exactly as loudly as prose does.
rc=0
git -c core.quotePath=false grep --no-color -a -c -e '' > "$hits" 2> "$errs" || rc=$?
if [ "$rc" -gt 1 ]; then
	echo "FAIL: git grep exited ${rc} while counting the tracked files." >&2
	sed 's/^/  /' "$errs" >&2
	exit 1
fi
read_count=$(wc -l < "$hits")
if [ "$read_count" -ne "$regular" ]; then
	echo "FAIL: git grep read ${read_count} tracked file(s); ${regular} regular," >&2
	echo "non-empty tracked file(s) exist. A file this check did not read is not" >&2
	echo "a file it may call clean." >&2
	exit 1
fi

# EVERY rule over EVERY file, failures reported together.
scan() { # scan <class> <remedy>
	class="$1"
	remedy="$2"
	: > "$hits"
	for variant in "" ".i"; do
		file="$pattern_dir/$class$variant"
		[ -s "$file" ] || continue
		flag=''
		[ "$variant" = ".i" ] && flag='-i'
		rc=0
		# shellcheck disable=SC2086
		git -c core.quotePath=false grep --no-color -a -n -E $flag -f "$file" >> "$hits" 2> "$errs" || rc=$?
		if [ "$rc" -gt 1 ]; then
			echo "FAIL: git grep exited ${rc} scanning for ${class}." >&2
			sed 's/^/  /' "$errs" >&2
			exit 1
		fi
		# The symlink values, in the same path:line:text shape.
		rc=0
		# shellcheck disable=SC2086
		grep -a -E $flag -f "$file" -- "$links" >> "$hits" 2> "$errs" || rc=$?
		if [ "$rc" -gt 1 ]; then
			echo "FAIL: grep exited ${rc} scanning symlink values for ${class}." >&2
			sed 's/^/  /' "$errs" >&2
			exit 1
		fi
	done
	# A line both rule variants match is one violation, not two.
	sort -u "$hits" -o "$hits"
	# Waived lines drop out here. `|| true`: grep -v exits 1 when EVERY hit
	# was waived, which is the clean outcome, not an error.
	grep -a -v -E -e "$WAIVER" "$hits" > "$hits.kept" || true
	mv "$hits.kept" "$hits"
	[ -s "$hits" ] || return 0
	echo ""
	echo "VIOLATION: ${class}"
	echo "  ${remedy}"
	# Path, line and rule only, never the matched text (handbook
	# ci-standard.md §5): a CI log is read by every agent with repository
	# access, and the text is the fleet value this gate exists to keep out of
	# public view. A hit whose path holds a colon cannot be split from its
	# text, so it is reported without either.
	LC_ALL=C tr '\000-\010\013\014\016-\037\177' '?' < "$hits" |
		sed -n -e 's/^\([^:]*:[0-9][0-9]*\):.*$/\1/p' -e t -e "s/.*/(a path containing ':')/p" |
		while IFS= read -r at; do printf '    %s: %s\n' "$at" "$class"; done
	wc -l < "$hits" >> "$found"
}

echo "checking ${enumerated} tracked paths (${regular} files read, ${symlinks} symlink values, ${empty} empty, ${missing} deleted in the working tree) against ${pattern_count} fleet rule(s) from ${patterns_origin}"

scan lab-address \
	"Use an RFC 5737 documentation address (192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24) or a name under example.com. A value that must stay configurable belongs in the environment or a gitignored local file."
scan lab-host \
	"Name the role, not the machine: gpu-host.example.com, ci-runner, db.example.com."
scan owner-path \
	"Use a repository-relative path, \$HOME, \$XDG_CONFIG_HOME/... or <install-dir>."

# PATHS, not content. The listing is proven newline-free above, so one path per
# line is exact.
tr '\000' '\n' < "$list" | grep -E -e "$INTERNAL_ARTEFACT" | grep -v -E -e "$ENV_TEMPLATE" > "$hits" || true
if [ -s "$hits" ]; then
	echo ""
	echo "VIOLATION: internal-artefact"
	echo "  Untrack it with 'git rm --cached <path>'; .gitignore already keeps it out of the next commit."
	sed 's/^/    /' "$hits"
	wc -l < "$hits" >> "$found"
fi

# EXECUTABLES, by leading bytes, less the exact paths EXECUTABLE_EXEMPT names.
exempt="$pattern_dir/exempt"
printf '%s\n' "$EXECUTABLE_EXEMPT" | grep -v -e '^#' -e '^[[:space:]]*$' > "$exempt" || true
if [ -s "$exempt" ]; then
	grep -v -x -F -f "$exempt" "$execs" > "$hits" || true
else
	cp "$execs" "$hits"
fi
if [ -s "$hits" ]; then
	echo ""
	echo "VIOLATION: executable"
	echo "  A compiled executable publishes whatever its build wrote into it. Untrack it"
	echo "  with 'git rm --cached <path>' and ignore its path in .gitignore; if it must be"
	echo "  tracked, add the exact path to EXECUTABLE_EXEMPT with the reason."
	sed 's/^/    /' "$hits"
	wc -l < "$hits" >> "$found"
fi

total=0
while read -r n; do
	total=$((total + n))
done < "$found"

if [ "$total" -ne 0 ]; then
	echo ""
	echo "FAIL: ${total} line(s) above are not publicly releasable." >&2
	echo "Every tracked file publishes. Scrub a fleet value, or waive the line with" >&2
	echo "'public-release-ok: <reason>' when naming it is the line's meaning; untrack" >&2
	echo "an artefact or executable as its VIOLATION says." >&2
	exit 1
fi

echo "ok  read ${read_count} of ${regular} tracked files and ${symlinks} symlink value(s), none an executable; publicly releasable"
