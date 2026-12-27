//go:build qrdb_sql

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

package gorm

import "strconv"

// UnsupportedTransportError is returned by Open when the DSN names a
// transport GORM cannot run over.
//
// The REST and gRPC SQL API accepts a single statement per request with no
// field for bind parameters, no session affinity for transactions, and no
// typed result metadata; sdk/go/driver already refuses parameters and
// transactions on those schemes. GORM issues parameterized statements and
// wraps writes in transactions, so the DSN is refused here rather than opened
// and left to fail on the first query.
type UnsupportedTransportError struct {
	// Scheme is the DSN scheme that was refused ("rest" or "grpc").
	Scheme string
}

// Error returns a human-readable description naming the refused scheme and
// the alternatives that do work.
func (e *UnsupportedTransportError) Error() string {
	return "gorm: qrdb " + strconv.Quote(e.Scheme) + " transport does not support GORM " +
		"(no bind parameters, transactions, or typed results over the network SQL API); " +
		"use a node:// DSN, or gorm.io/driver/mysql over qrdb's MySQL wire port"
}
