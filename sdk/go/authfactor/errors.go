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

package authfactor

// NilTransportError is returned by New when the inner AuthFactorClient is nil.
// Callers can match on this typed error to distinguish a programming mistake
// (forgetting to wire a transport) from a runtime failure.
type NilTransportError struct{}

// Error implements the error interface.
func (*NilTransportError) Error() string {
	return "authfactor: nil transport client"
}

// NilRequestError is returned when a Client method is called with a nil
// request struct. Method identifies which entry point received the nil.
type NilRequestError struct {
	Method string
}

// Error implements the error interface.
func (e *NilRequestError) Error() string {
	return "authfactor: nil request for " + e.Method
}
