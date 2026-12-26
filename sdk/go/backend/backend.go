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

package backend

import "github.com/jeremyhahn/go-qrdb/pkg/backend"

// ---------------------------------------------------------------------------
// Backend interfaces
// ---------------------------------------------------------------------------

// SMAdapter is the state machine adapter interface used by LocalBackend.
type SMAdapter = backend.SMAdapter

// ---------------------------------------------------------------------------
// Backend implementations
// ---------------------------------------------------------------------------

// LocalBackend wraps a state machine as a local (non-Raft) backend.
type LocalBackend = backend.LocalBackend

// SimpleStateMachine is a simple state machine implementation backed by
// a storage engine.
type SimpleStateMachine = backend.SimpleStateMachine

// ---------------------------------------------------------------------------
// Backend error types
// ---------------------------------------------------------------------------

// BackendClusterOperationError is returned when a cluster operation fails.
type BackendClusterOperationError = backend.ClusterOperationError

// BackendUnsupportedOperationError is returned when an operation is not
// supported by the backend.
type BackendUnsupportedOperationError = backend.UnsupportedOperationError

// BackendClosedError is returned when an operation is attempted on a
// closed backend.
type BackendClosedError = backend.BackendClosedError

// BackendLookupTypeError is returned when a lookup query has an unexpected type.
type BackendLookupTypeError = backend.LookupTypeError

// ---------------------------------------------------------------------------
// Constructors
// ---------------------------------------------------------------------------

// NewLocalBackend creates a new LocalBackend wrapping the given state machine.
var NewLocalBackend = backend.NewLocalBackend

// NewSimpleStateMachine creates a new SimpleStateMachine backed by storage.
var NewSimpleStateMachine = backend.NewSimpleStateMachine
