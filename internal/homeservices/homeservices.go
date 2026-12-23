// Copyright 2025 Jeremy Hahn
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

// Package homeservices is the module-internal seam through which the service
// registry reaches the engines of a tenant's standalone home, which the
// lifecycle package opens and the server package cannot import.
package homeservices

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Services are the un-namespaced engines of one tenant's home.
type Services struct {
	KV          service.KVServicer
	MVCC        service.MVCCKVServicer
	Transaction service.TransactionServicer
	Lease       service.LeaseServicer
	Watch       service.WatchServicer
}

// Opener opens tenants' standalone homes.
type Opener interface {
	// OpenHomeServices returns the engines of tenantID's home and counts one
	// operation on it until release runs. The home is not closed while one is
	// counted, so the engines must not be used after release and an operation
	// must not hold them for an unbounded time: a seal waits for it.
	OpenHomeServices(ctx context.Context, tenantID string) (svcs *Services, release func(), err error)
}
