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

package algparams

import "strconv"

// MissingHeaderError is returned when a record does not start with an
// algorithm header of the version this build reads. The record is refused: no
// algorithm is assumed for it.
type MissingHeaderError struct{}

func (e *MissingHeaderError) Error() string {
	return "algparams: the record does not start with a version " +
		strconv.Itoa(headerVersion) + " algorithm header"
}

// MalformedHeaderError is returned when a header is cut short or its fields
// contradict each other.
type MalformedHeaderError struct {
	Reason string
}

func (e *MalformedHeaderError) Error() string {
	return "algparams: malformed algorithm header: " + e.Reason
}

// UnsupportedAlgorithmError is returned when a header names an algorithm this
// build does not have, or one it does not allow, and when a primitive is asked
// of a header that names none for that use.
type UnsupportedAlgorithmError struct {
	// Use is what the algorithm was named for: "AEAD", "KDF" or "MAC".
	Use string
	// Name is the identifier as it was read; empty when the header names none.
	Name string
	// FIPS reports that the build has the algorithm and FIPS 140 mode forbids it.
	FIPS bool
}

func (e *UnsupportedAlgorithmError) Error() string {
	switch {
	case e.Name == "":
		return "algparams: the header names no " + e.Use
	case e.FIPS:
		return "algparams: " + e.Use + " " + strconv.Quote(e.Name) + " is not allowed in FIPS 140 mode"
	default:
		return "algparams: unsupported " + e.Use + " " + strconv.Quote(e.Name)
	}
}
