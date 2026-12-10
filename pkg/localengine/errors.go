// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package localengine

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// LocalStorageError is returned when NewStorage fails to open the
// node-local storage backend for a raft-free composition.
type LocalStorageError struct {
	// Backend is the storage backend that failed to open.
	Backend database.BackendType
	Err     error
}

// Error implements the error interface.
func (e *LocalStorageError) Error() string {
	return "localengine: local " + string(e.Backend) + " storage: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LocalStorageError) Unwrap() error {
	return e.Err
}

// UnsupportedLocalBackendError is returned when NewStorage is asked
// for a backend type it does not recognize.
type UnsupportedLocalBackendError struct {
	// Backend is the unrecognized backend type.
	Backend database.BackendType
}

// Error implements the error interface.
func (e *UnsupportedLocalBackendError) Error() string {
	return "localengine: unsupported local storage backend " + strconv.Quote(string(e.Backend))
}

// StoreBackendMismatchError is returned by CheckNodeStoreBackend (and so by
// NewStorage and a standalone node's boot) when the data directory
// already holds a node store of another backend than the configured one.
// Opening the configured backend would serve a fresh, empty store beside the
// existing data, so the node refuses before it creates or opens anything:
// no marker is written, nothing is migrated and nothing is deleted. The way
// out is to set storage.backend to the backend the directory holds (Found).
type StoreBackendMismatchError struct {
	// DataDir is the node's data directory.
	DataDir string
	// Found is the backend whose node store the directory holds.
	Found database.BackendType
	// Configured is the backend storage.backend selects.
	Configured database.BackendType
}

// Error implements the error interface.
func (e *StoreBackendMismatchError) Error() string {
	return "localengine: data directory " + strconv.Quote(e.DataDir) + " holds a " + string(e.Found) +
		" node store, but storage.backend is " + strconv.Quote(string(e.Configured)) +
		"; set storage.backend to " + strconv.Quote(string(e.Found)) + " to serve it"
}

// LocalEngineError is returned when NewEngine fails to construct the
// store engine for a raft-free composition.
type LocalEngineError struct {
	Err error
}

// Error implements the error interface.
func (e *LocalEngineError) Error() string {
	return "localengine: local engine: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LocalEngineError) Unwrap() error {
	return e.Err
}

// ObjstoreBarrierSealedError reports an objstore LSM store (object-storage-lsm)
// opened while the at-rest barrier is sealed. Its SSTables are sealed by the
// barrier, so the open fails closed before any store is opened or file
// created, rather than reading ciphertext it cannot decrypt.
type ObjstoreBarrierSealedError struct{}

// Error implements the error interface.
func (e *ObjstoreBarrierSealedError) Error() string {
	return "localengine: the storage barrier is sealed; an objstore LSM store cannot open until it is unsealed (object-storage-lsm, fails closed)"
}

// ObjstoreNotLinkedError reports an objstore node store requested from a
// binary that does not link pkg/localengine/objstorelsm, the package that
// registers its opener (RegisterObjstoreOpener). It is refused before
// anything is created.
type ObjstoreNotLinkedError struct{}

// Error implements the error interface.
func (e *ObjstoreNotLinkedError) Error() string {
	return "localengine: the objstore backend is not linked into this binary (import github.com/jeremyhahn/go-qrdb/pkg/localengine/objstorelsm)"
}

// HomeEnginesExhaustedError is returned when a tenant's home engine must open
// but every one of the node's storage.tenant_homes.max_open homes is busy (an
// open watch, a live lease, an open transaction or import session, a running
// vector job), so none can close to make room. It is retryable: a home frees
// as soon as its work ends. It lives here, below the transports' error
// classifier, so the classifier can name it; pkg/server re-exports it.
type HomeEnginesExhaustedError struct {
	// MaxOpen is storage.tenant_homes.max_open.
	MaxOpen int
}

// Error implements the error interface.
func (e *HomeEnginesExhaustedError) Error() string {
	return "localengine: all " + strconv.Itoa(e.MaxOpen) +
		" tenant home engines (storage.tenant_homes.max_open) are busy; retry shortly"
}

// FileLimitError is returned by CheckFileLimit when the process's open-file
// limit (RLIMIT_NOFILE) is below what the configured number of open tenant
// homes can hold at once: Required is max_open × HomeFileBudget plus the
// node's own reserve, Limit is the soft limit the process runs with.
type FileLimitError struct {
	// MaxOpen is storage.tenant_homes.max_open.
	MaxOpen int
	// Required is the descriptor count the node needs.
	Required uint64
	// Limit is the process's soft RLIMIT_NOFILE.
	Limit uint64
}

// Error implements the error interface.
func (e *FileLimitError) Error() string {
	return "localengine: the open-file limit (RLIMIT_NOFILE) is " + strconv.FormatUint(e.Limit, 10) +
		", below the " + strconv.FormatUint(e.Required, 10) + " descriptors storage.tenant_homes.max_open " +
		strconv.Itoa(e.MaxOpen) + " needs; raise the limit (ulimit -n) or lower storage.tenant_homes.max_open"
}
