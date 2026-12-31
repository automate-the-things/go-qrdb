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

// Package tsrange decides which request form the Go SDK's network transports
// use for a time-series delete.
//
// A server of wire version 3 reads an end of 0, and an end or a start in the
// years before 1970, as a bound that was not given, or as one after every
// point. It would delete points outside the range and report success. The SDK
// does not know the version of the server it talks to, so it sends such a range
// in a form that a version 3 server refuses before it deletes anything. Every
// other range keeps the form both versions read the same way.
package tsrange

// NeedsExactBounds reports whether only a server that reads a bound of 0 or less
// as written may be given this range. A nil bound is no bound.
func NeedsExactBounds(startNs, endNs *int64) bool {
	return (startNs != nil && *startNs < 0) || (endNs != nil && *endNs <= 0)
}
