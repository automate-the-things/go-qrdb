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
