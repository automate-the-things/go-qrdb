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

package ledger

import "strconv"

// AmbiguousValueError is a history that writes one value to one key from two
// operations, so a read of that value cannot be attributed to either.
type AmbiguousValueError struct {
	Key   string
	Value string
	OpIDs []uint64
}

func (e *AmbiguousValueError) Error() string {
	s := "ledger: key " + strconv.Quote(e.Key) + ": value " + strconv.Quote(e.Value) + " written by more than one op:"
	for _, id := range e.OpIDs {
		s += " " + strconv.FormatUint(id, 10)
	}
	return s
}
