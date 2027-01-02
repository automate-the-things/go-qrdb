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

// Package homegen carries the generation of an open standalone home from
// the node's home opener (lifecycle.AttachLocalTenantHomes) to the tenant
// package's home admission, inside the module only: no exported type of
// either package names it, so a third-party tenant.HomeOpener takes on no
// generation contract.
package homegen

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Opener is a home opener that also reports the generation of the open
// home the store serves: nonzero and different for every open of any home,
// so the caller can tell a home opened anew from the one it used last
// without comparing or retaining stores. S is the store type
// (tenant.HomeKVStore), a parameter so this package imports neither side.
type Opener[S any] interface {
	OpenHomeGeneration(ctx context.Context, tb *seal.TenantBarrier) (store S, gen uint64, release func(), err error)
}
