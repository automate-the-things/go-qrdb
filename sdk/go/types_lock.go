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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/lock"

// ---------------------------------------------------------------------------
// Lock types
// ---------------------------------------------------------------------------

// Lock represents an acquired distributed lock. It carries the fencing token
// used to detect stale holders.
type Lock = lock.Lock

// LockOptions configures lock acquisition behavior.
type LockOptions = lock.LockOptions

// ---------------------------------------------------------------------------
// Lock interface
// ---------------------------------------------------------------------------

// Locker is the distributed lock interface.
type Locker = lock.Locker

// ---------------------------------------------------------------------------
// Lock error types
// ---------------------------------------------------------------------------

// LockHeldError is returned when a lock cannot be acquired because it is held
// by a different owner.
type LockHeldError = lock.LockHeldError

// NotLockHolderError is returned when an unlock or extend operation supplies
// a fencing token that does not match the current lock state.
type NotLockHolderError = lock.NotLockHolderError

// LockNotFoundError is returned when an operation targets a key that is not
// currently locked.
type LockNotFoundError = lock.LockNotFoundError

// ---------------------------------------------------------------------------
// Lock sentinel errors
// ---------------------------------------------------------------------------

var (
	// ErrInvalidTTL is returned when a LockOptions TTL is zero or negative.
	ErrInvalidTTL = lock.ErrInvalidTTL

	// ErrEmptyKey is returned when a LockOptions key is empty.
	ErrEmptyKey = lock.ErrEmptyKey
)

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

// NewLocker creates a new distributed lock service. All four service
// dependencies are required.
var NewLocker = lock.NewLocker
