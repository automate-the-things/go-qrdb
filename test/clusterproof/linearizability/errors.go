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

//go:build clusterproof

package linearizability

import (
	"strconv"
	"time"
)

// TimeoutError is a key whose operations the search could not decide within
// the checker's timeout: neither a linear order nor proof that none exists.
type TimeoutError struct {
	Key     string
	Ops     int
	Timeout time.Duration
}

func (e *TimeoutError) Error() string {
	return "linearizability: key " + strconv.Quote(e.Key) + ": " + strconv.Itoa(e.Ops) +
		" operations undecided after " + e.Timeout.String()
}

// UndecidableError reports a key holding more indeterminate writes than the
// search can bound: each one overlaps every later operation on the key, so
// deciding it would take memory exponential in their count. Check refuses
// the key before any search starts.
type UndecidableError struct {
	Key           string
	Ops           int
	Indeterminate int
	Limit         int
}

func (e *UndecidableError) Error() string {
	return "linearizability: key " + strconv.Quote(e.Key) + ": " + strconv.Itoa(e.Ops) +
		" operations with " + strconv.Itoa(e.Indeterminate) +
		" indeterminate writes exceed the search bound of " + strconv.Itoa(e.Limit) +
		"; undecidable without unbounded memory"
}

// AmbiguousCASError is a compare-and-swap with no expected value. The history
// format cannot tell an empty comparand from an absent one, and the two mean
// different things to a store, so the checker refuses rather than guess.
type AmbiguousCASError struct {
	ID uint64
}

func (e *AmbiguousCASError) Error() string {
	return "linearizability: op " + strconv.FormatUint(e.ID, 10) + ": cas without an expected value"
}
