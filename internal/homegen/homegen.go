// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
