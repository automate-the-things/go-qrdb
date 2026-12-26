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

package homestorage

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

// Opener opens tenants' standalone homes. It is the seam through which the
// service registry reaches the engines of a home, which the lifecycle package
// opens and the server package cannot import.
type Opener interface {
	// OpenHomeServices returns the engines of tenantID's home and counts one
	// operation on it until release runs. The home is not closed while one is
	// counted, so the engines must not be used after release and an operation
	// must not hold them for an unbounded time: a seal waits for it.
	OpenHomeServices(ctx context.Context, tenantID string) (svcs *Services, release func(), err error)
}
