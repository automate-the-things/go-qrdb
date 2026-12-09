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
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestIsolationFloor_RefusalIsTerminal: a configured strict floor refused
// because a tenant still holds data on a node-keyed log, or its audit chain
// on the system shard, is attempted once. A retry meets the same data, and
// each attempt writes another tightening marker and isolation epoch that
// fence the tenant's valid shared writes; the stored floor stands and the
// start goes on, with no retry left running in the background.
func TestIsolationFloor_RefusalIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"node-keyed logs", &tenant.NodeKeyLogsError{TenantID: "acme", Count: 1}},
		{"system audit route", fmt.Errorf("tightening acme: %w", &tenant.SystemAuditRouteError{TenantID: "acme"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The refusal repeats for as long as the data stays, well past
			// the start's wait: a retry would never see anything else.
			errs := make([]error, 1000)
			for i := range errs {
				errs[i] = tc.err
			}
			svc := &gatedFloorService{
				floor:   tenant.ClusterIsolationPolicyOperatorAccess,
				setErrs: errs,
				check:   activeCheck,
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := applyIsolationFloor(ctx, svc, "strict", floorRetryPolicy{wait: 50 * time.Millisecond, retry: time.Millisecond})
			select {
			case <-done:
			default:
				cancel()
				<-done
				t.Fatal("the refused floor is still being retried in the background after the start's wait")
			}
			floor, sets := svc.state()
			if sets != 1 {
				t.Fatalf("set attempts = %d, want 1 (a refusal on the tenant's data is not retried)", sets)
			}
			if floor != tenant.ClusterIsolationPolicyOperatorAccess {
				t.Fatalf("floor = %q, want the stored operator-access to stand", floor)
			}
		})
	}
}
