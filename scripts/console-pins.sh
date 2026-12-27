# shellcheck shell=sh disable=SC2034 # read by make and sourced; no use here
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
# The console pin: the one release of qrdb-console that a webui build embeds.
# The six values are one set. `scripts/stage-console.sh bump <version>` writes
# them together; none is changed by hand.

# The release, without the v of its tag, or none while no release is pinned.
# With none the digest, the checksum and the signer are none too.
CONSOLE_VERSION=none
# The OCI artifact that carries the bundle, and its digest (sha256:...).
CONSOLE_ARTIFACT=ghcr.io/automate-the-things/qrdb-console
CONSOLE_DIGEST=none
# The SHA-256 of qrdb-console-<version>.tar.gz in that artifact.
CONSOLE_BUNDLE_SHA256=none
# The certificate identity that signs the artifact, qrdb-console's release.yml
# at the tag of CONSOLE_VERSION, and the issuer that vouches for it.
CONSOLE_SIGNER=none
CONSOLE_SIGNER_ISSUER=https://token.actions.githubusercontent.com
