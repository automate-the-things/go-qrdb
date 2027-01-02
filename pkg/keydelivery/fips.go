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

package keydelivery

import quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

// fipsMode is the stack's single FIPS 140 mode predicate (re-exported by
// pkg/seal as FIPSEnabled). It is a variable so a test can assert the FIPS
// ruling in a standard runtime and the standard ruling in a FIPS one.
var fipsMode = quicraftseal.FIPSEnabled

// SuiteNotApprovedError is returned when a suite that is not FIPS 140-3
// approved is asked for in FIPS mode. X25519 is not an approved key
// agreement, so DHKEM(X25519) and the ML-KEM-768 + X25519 hybrid are both
// refused: a deployment that has asked for FIPS mode is never handed an
// envelope built on them, even where the runtime would tolerate it.
type SuiteNotApprovedError struct {
	// Name is the refused KEM name.
	Name string
}

// Error returns a human-readable description.
func (e *SuiteNotApprovedError) Error() string {
	return "keydelivery: KEM " + `"` + e.Name + `"` + " is not FIPS 140-3 approved"
}
