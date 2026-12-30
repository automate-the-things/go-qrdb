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

package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// RefuseStrictTenantsWithoutAuth is the start check of a node whose
// authentication is disabled (Infra.AuthEnabled false): a persisted tenant
// whose effective isolation policy is strict -- its own policy, or the
// stored cluster floor it inherits -- refuses the start with
// *tenant.StrictIsolationAuthDisabledError, since the node would bind every
// caller to the tenant it names. A tenant list or floor that cannot be read
// is retried for the same bound as the isolation floor and then refuses the
// start. A node with authentication enabled passes without a read. The
// stored floor includes the strict floor a FIPS-140 build applied on an
// earlier start (ApplyFIPSIsolationFloor).
func RefuseStrictTenantsWithoutAuth(ctx context.Context, svc any) error {
	return refuseStrictTenantsWithoutAuth(ctx, svc, defaultFloorRetry)
}

func refuseStrictTenantsWithoutAuth(ctx context.Context, svc any, policy floorRetryPolicy) error {
	waitCtx, cancel := context.WithTimeout(ctx, policy.wait)
	defer cancel()
	for {
		err := tenant.RefuseStrictTenantsWithoutAuth(waitCtx, svc)
		var refused *tenant.StrictIsolationAuthDisabledError
		if err == nil || errors.As(err, &refused) {
			return err
		}
		timer := time.NewTimer(policy.retry)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}
