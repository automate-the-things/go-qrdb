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

import (
	"fmt"
	"strings"
)

// OwnerKeyCeremonyRequiredError is returned when an owner-key barrier is
// initialized or unsealed through an entry point that takes credentials, when
// its sealed blob is imported from another node, or when recovery keys are
// generated, used, exported or imported for it or would replace its records.
// The node holds nothing that opens such a barrier: it is sealed with
// BeginOwnerKeySeal and OwnerKeySeal.Finish, and opened with
// BeginOwnerKeyOpen and FinishOwnerKeyOpen.
type OwnerKeyCeremonyRequiredError struct{}

func (e *OwnerKeyCeremonyRequiredError) Error() string {
	return "qrdb/seal: an owner-key barrier is sealed and opened by its owner's client, not with credentials, recovery shares or an imported blob"
}

// OwnerKeySealUsedError is returned by OwnerKeySeal.Finish when the seal was
// already finished or discarded. Its root key is gone; begin a new seal.
type OwnerKeySealUsedError struct{}

func (e *OwnerKeySealUsedError) Error() string {
	return "qrdb/seal: this owner-key seal was already finished or discarded"
}

// OwnerKeyNotListedError is returned when the barrier holds no wrap for the
// entry a caller named.
type OwnerKeyNotListedError struct{}

func (e *OwnerKeyNotListedError) Error() string {
	return "qrdb/seal: the barrier has no owner-key wrap for this entry"
}

// OwnerKeyMismatchError is returned when the key a client gives back is not
// the root key of this barrier. Nothing is written and nothing is counted: the
// next attempt is judged on its own.
type OwnerKeyMismatchError struct{}

func (e *OwnerKeyMismatchError) Error() string {
	return "qrdb/seal: the key is not the root key of this barrier"
}

// LastOwnerKeyError is returned when a caller drops the only wrap a barrier
// has left. Without it nothing opens the barrier again.
type LastOwnerKeyError struct{}

func (e *LastOwnerKeyError) Error() string {
	return "qrdb/seal: the last owner-key wrap of a barrier cannot be dropped"
}

// OwnerKeyWrapInvalidError is returned when a client gives a wrap, or a list
// of wraps, the barrier does not store, or names a wrap to replace that is not
// the stored one. Err is the cause where there is one, for example
// *algparams.UnsupportedAlgorithmError.
type OwnerKeyWrapInvalidError struct {
	Reason string
	Err    error
}

func (e *OwnerKeyWrapInvalidError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("qrdb/seal: owner-key wrap refused: %s: %v", e.Reason, e.Err)
	}
	return "qrdb/seal: owner-key wrap refused: " + e.Reason
}

// Unwrap returns the cause.
func (e *OwnerKeyWrapInvalidError) Unwrap() error { return e.Err }

// OwnerKeyRecordError is returned when the stored record of a barrier's wraps
// is missing or cannot be read.
type OwnerKeyRecordError struct {
	Reason string
	Err    error
}

func (e *OwnerKeyRecordError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("qrdb/seal: owner-key record: %s: %v", e.Reason, e.Err)
	}
	return "qrdb/seal: owner-key record: " + e.Reason
}

// Unwrap returns the cause.
func (e *OwnerKeyRecordError) Unwrap() error { return e.Err }

// OwnerKeyNoCommonAlgorithmError is returned when the client has none of the
// algorithms a wrap can be made, or was made, with.
type OwnerKeyNoCommonAlgorithmError struct {
	// Use is what the algorithm is for: "AEAD" or "KDF".
	Use string
	// Accepted lists the algorithms the client would need one of.
	Accepted []string
}

func (e *OwnerKeyNoCommonAlgorithmError) Error() string {
	return fmt.Sprintf("qrdb/seal: the client has no %s this owner-key wrap can use (accepted: %s)",
		e.Use, strings.Join(e.Accepted, ", "))
}
