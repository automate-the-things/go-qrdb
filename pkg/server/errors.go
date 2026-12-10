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

package server

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// HomeEnginesExhaustedError is returned by LocalHomeEngines and TenantVectors
// when a tenant's home must open but all storage.tenant_homes.max_open homes
// are busy. Retryable. The type is declared in pkg/localengine so the
// transports' error classifier, which this package imports, can name it.
type HomeEnginesExhaustedError = localengine.HomeEnginesExhaustedError

// HomeTenantNotFoundError is returned by LocalHomeEngines and TenantVectors
// for a tenant the node's barrier registry does not hold: no home is opened
// and nothing is created for it. It unwraps to seal.ErrTenantNotFound.
type HomeTenantNotFoundError struct {
	// TenantID is the tenant asked for.
	TenantID string
}

// Error implements the error interface.
func (e *HomeTenantNotFoundError) Error() string {
	return "server: no tenant home for tenant " + strconv.Quote(e.TenantID) + ": the tenant has no barrier on this node"
}

// Unwrap returns seal.ErrTenantNotFound.
func (e *HomeTenantNotFoundError) Unwrap() error { return seal.ErrTenantNotFound }

// HomeDataRootError is returned when a tenant's data root cannot be resolved
// or created for its home engine or vector store.
type HomeDataRootError struct {
	// TenantID is the tenant whose data root failed.
	TenantID string
	Err      error
}

// Error implements the error interface.
func (e *HomeDataRootError) Error() string {
	return "server: tenant " + strconv.Quote(e.TenantID) + " data root: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *HomeDataRootError) Unwrap() error { return e.Err }
