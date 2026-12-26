// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package tlsconfig

import (
	"crypto/fips140"
	"crypto/tls"
	"slices"
)

// standardGroups is the key-exchange list outside FIPS 140-3 mode. The first
// five are go-quicraft's pq-key-exchange list, in its order; the rest are the
// groups crypto/tls offers by default beyond them, so nothing it offers is
// removed.
var standardGroups = []tls.CurveID{
	tls.X25519MLKEM768,
	tls.SecP256r1MLKEM768,
	tls.X25519,
	tls.CurveP256,
	tls.CurveP384,
	tls.SecP384r1MLKEM1024,
	tls.CurveP521,
}

// fipsGroups is the list in FIPS 140-3 mode. The hybrids whose classical half
// is an approved curve come first. X25519 alone is absent: crypto/tls does not
// offer it in this mode.
var fipsGroups = []tls.CurveID{
	tls.SecP256r1MLKEM768,
	tls.SecP384r1MLKEM1024,
	tls.X25519MLKEM768,
	tls.CurveP256,
	tls.CurveP384,
	tls.CurveP521,
}

// fipsEnabled is a variable so a test can assert both lists in one runtime.
var fipsEnabled = fips140.Enabled

// groups returns a fresh copy of the list for this process. FIPS 140-3 mode is
// read at run time, as pkg/clusterenroll does: one binary serves both.
func groups() []tls.CurveID {
	if fipsEnabled() {
		return slices.Clone(fipsGroups)
	}
	return slices.Clone(standardGroups)
}
