// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
