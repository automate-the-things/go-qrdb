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

package seal

// BackendPinUnsupportedError is the refusal of an unseal request that carries
// a backend PIN on a node whose program registered no receiver for one. It is
// returned before the barrier is touched, so a sealed barrier stays sealed.
type BackendPinUnsupportedError struct{}

// Error implements error.
func (*BackendPinUnsupportedError) Error() string {
	return "qrdb/seal: this node takes no backend PIN; the barrier was not touched, unseal without one"
}

// BackendPinRefusedError is returned by an unseal request whose backend PIN
// the program's receiver refused. The barrier is open and stays open: the PIN
// is given again with another unseal request, without a seal.
type BackendPinRefusedError struct {
	// Err is the receiver's own error. It is nil on a remote client: the
	// receiver was handed the PIN and its text may quote it, so neither Err nor
	// its text ever leaves the process, and Error does not include it.
	Err error
}

// Error implements error. It does not contain the receiver's text.
func (*BackendPinRefusedError) Error() string {
	return "qrdb/seal: the backend PIN was refused; the barrier is open, give the PIN again without sealing it"
}

// Unwrap returns the receiver's error.
func (e *BackendPinRefusedError) Unwrap() error { return e.Err }
