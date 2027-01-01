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
# check-trivy-db.sh: fails when the trivy vulnerability database is older than the allowed age.

set -eu

MAX_AGE_HOURS="${1:-24}"
BIN="${2:-trivy}"

case "$MAX_AGE_HOURS" in
'' | *[!0-9]* | 0)
	echo "FAIL: max-age-hours must be a positive whole number of hours, got '${MAX_AGE_HOURS}'." >&2
	exit 1
	;;
esac

command -v "$BIN" >/dev/null 2>&1 || {
	echo "FAIL: ${BIN} is not installed, so the age of the vulnerability database is unknown." >&2
	echo "      An unknown age is not a young one. The scanner is baked into the" >&2
	echo "      devcontainer at TRIVY_VERSION; \`make trivy\` refuses the same way (#299)." >&2
	exit 1
}

if ! report=$("$BIN" version --format json 2>&1) || [ -z "$report" ]; then
	echo "FAIL: \`${BIN} version --format json\` did not answer." >&2
	printf '%s\n' "$report" | sed 's/^/      /' >&2
	exit 1
fi

# Scoped to the VulnerabilityDB object before the timestamp is read. trivy also
# reports a JavaDB with an UpdatedAt of its own, and a pattern matching the
# field name alone would grade this gate on the age of a database it does not
# consult. The object has no nested objects, so [^}] is a sufficient boundary.
vulndb=$(printf '%s\n' "$report" |
	sed -n 's/.*"VulnerabilityDB"[[:space:]]*:[[:space:]]*{\([^}]*\)}.*/\1/p')

[ -n "$vulndb" ] || {
	echo "FAIL: ${BIN} reports no vulnerability database." >&2
	printf '%s\n' "$report" | sed 's/^/      /' >&2
	echo "      With an empty cache trivy prints only its own version, which is the" >&2
	echo "      shape above. There is nothing to scan with, so there is nothing this" >&2
	echo "      check can certify -- run \`trivy fs --download-db-only .\` first." >&2
	exit 1
}

updated=$(printf '%s\n' "$vulndb" |
	sed -n 's/.*"UpdatedAt"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')

[ -n "$updated" ] || {
	echo "FAIL: ${BIN} reports a vulnerability database with no UpdatedAt." >&2
	printf '%s\n' "$report" | sed 's/^/      /' >&2
	echo "      The field this check reads has moved or been renamed. That is a" >&2
	echo "      failure and not a pass: the age is unknown either way." >&2
	exit 1
}

# RFC 3339 in UTC, which is what trivy writes. An offset form would be read as
# UTC and misdated by up to a day, so it is refused rather than guessed at.
epoch=$(printf '%s\n' "$updated" | awk '
	function days(y, m, d,   era, yoe, doy, doe) {
		if (m <= 2) y -= 1
		era = int((y >= 0 ? y : y - 399) / 400)
		yoe = y - era * 400
		doy = int((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5) + d - 1
		doe = yoe * 365 + int(yoe / 4) - int(yoe / 100) + doy
		return era * 146097 + doe - 719468
	}
	/^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9](\.[0-9]+)?Z$/ {
		d = days(substr($0, 1, 4) + 0, substr($0, 6, 2) + 0, substr($0, 9, 2) + 0)
		t = (substr($0, 12, 2) + 0) * 3600 + (substr($0, 15, 2) + 0) * 60 + (substr($0, 18, 2) + 0)
		printf "%d\n", d * 86400 + t
	}
') || epoch=""

[ -n "$epoch" ] || {
	echo "FAIL: ${BIN} reports UpdatedAt '${updated}', which is not an RFC 3339 UTC timestamp." >&2
	echo "      Expected YYYY-MM-DDThh:mm:ss[.fraction]Z. An offset form would be read" >&2
	echo "      as UTC and misdated by up to a day, so it is refused rather than" >&2
	echo "      guessed at -- an unreadable age is not a young one." >&2
	exit 1
}

now=$(date -u +%s)
age=$((now - epoch))
limit=$((MAX_AGE_HOURS * 3600))

[ "$age" -ge 0 ] || {
	echo "FAIL: ${BIN}'s vulnerability database is dated ${updated}, which is in the future." >&2
	echo "      No database was built after now. Either the cache metadata is wrong or" >&2
	echo "      this host's clock is, and both make the age meaningless." >&2
	exit 1
}

if [ "$age" -gt "$limit" ]; then
	echo "FAIL: ${BIN}'s vulnerability database is $((age / 3600))h old (updated ${updated}); the limit is ${MAX_AGE_HOURS}h." >&2
	echo "" >&2
	echo "      A scan against this database would report a verdict, exit 0 on a clean" >&2
	echo "      tree, and say nothing about the advisories published since. That is a" >&2
	echo "      gate green for the wrong reason, so it fails closed instead (#451)." >&2
	echo "" >&2
	echo "      trivy refreshes by reading NextUpdate out of the artifact it already" >&2
	echo "      holds, so a database claiming not to be expired is never re-downloaded" >&2
	echo "      however old it is. Refresh it: trivy fs --download-db-only ." >&2
	exit 1
fi

echo "ok  ${BIN} vulnerability database is $((age / 3600))h old (updated ${updated}, limit ${MAX_AGE_HOURS}h)"
