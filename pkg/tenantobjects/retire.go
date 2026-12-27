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

package tenantobjects

import (
	"context"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Retirer deletes a tenant's objects before the rest of its home is retired.
type Retirer struct {
	// Set holds the backends. Nil means the node has none, and only Next runs.
	Set *Set
	// Next retires the rest of the tenant's home. Nil means there is no more.
	Next tenant.HomeRetirer
}

var _ tenant.HomeRetirer = Retirer{}

// RetireTenantHome deletes every object of tenantID on every backend the
// tenant may use, and then calls Next. It asks every backend even when one
// fails, and joins the failures. A backend that does not answer is a failure,
// never an empty one, and Next does not run after a failure. A second call
// deletes what the first one left.
func (r Retirer) RetireTenantHome(ctx context.Context, tenantID string) error {
	// DeletePrefix adds the separator the prefix ends with.
	prefix := strings.TrimSuffix(Prefix(tenantID), "/")
	err := r.Set.eachFor(tenantID, func(store objstore.Store) error {
		// A filesystem store lists a missing root as empty, so it is asked
		// whether it is there first.
		if err := probe(ctx, store); err != nil {
			return err
		}
		_, err := objstore.DeletePrefix(ctx, store, prefix)
		return err
	})
	if err != nil {
		return err
	}
	if r.Next == nil {
		return nil
	}
	return r.Next.RetireTenantHome(ctx, tenantID)
}
