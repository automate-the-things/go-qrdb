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
// A server of wire version 3 reads a bound of 0, and a bound in the years before
// 1970, as one that was not given, or as one after every point. It would delete
// points outside the range and report success. Over MCP it also reads a bound
// through a float64, which rounds most of the larger ones. The SDK
// does not know the version of the server it talks to, so it sends such a range
// in a form that a version 3 server refuses before it deletes anything. Every
// other range keeps the form both versions read the same way.
package tsrange

// NeedsExactBounds reports whether only a server that reads a bound of 0 or less
// as written may be given this range. A nil bound is no bound.
func NeedsExactBounds(startNs, endNs *int64) bool {
	return (startNs != nil && *startNs <= 0) || (endNs != nil && *endNs <= 0)
}

// NeedsExactNumbers reports whether only a server that reads a bound with all
// its digits, and one of 0 or less as written, may be given this range: a
// float64 does not hold one of its bounds.
func NeedsExactNumbers(startNs, endNs *int64) bool {
	return NeedsExactBounds(startNs, endNs) || !fitsFloat64(startNs) || !fitsFloat64(endNs)
}

// fitsFloat64 reports whether ns is nil or survives a float64 unchanged. The
// largest timestamps round up to 1<<63, which no int64 holds.
func fitsFloat64(ns *int64) bool {
	if ns == nil {
		return true
	}
	f := float64(*ns)
	return f < 1<<63 && int64(f) == *ns
}
