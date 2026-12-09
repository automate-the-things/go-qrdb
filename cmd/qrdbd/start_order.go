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

package main

import (
	"context"
	"crypto/fips140"
	"errors"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fipsEnabled reports whether the process runs in FIPS 140-3 mode. A
// variable so the start tests can run the FIPS path.
var fipsEnabled = fips140.Enabled

// preBootWait bounds the start's wait for the isolation floor. A variable so
// the start tests can shorten it.
var preBootWait = lifecycle.IsolationFloorWait

// preBootOrderDone, when set, is called with the node's services once
// preBootOrder.run has passed, before any listener is bound. A test hook.
var preBootOrderDone func(*lifecycle.Node)

// preBootOrder is what a node settles after its feature gate starts and
// before it binds a listener: the cluster isolation floor.
type preBootOrder struct {
	// gate is the node's feature gate; nil on a standalone node.
	gate *featuregate.Gate
	// advertising is whether the node advertises its features (see
	// startFeatureGate). A node that does not never sees a feature
	// activate, so it does not wait for one.
	advertising bool
	// tenant is the node's tenant service; nil for none.
	tenant tenant.TenantServicer
	// fips is whether the node runs in FIPS 140-3 mode, which forces the
	// floor to strict and makes it a start condition.
	fips bool
	// configuredFloor is tenant.isolation_policy ("" for none).
	configuredFloor string
	// wait bounds the activation wait and the floor write together.
	wait time.Duration
}

// run settles the cluster isolation floor:
//
//  0. Refuse to start over a data directory that still holds a tenant
//     record without an isolated store (lifecycle.RefuseSharedTenantData,
//     row 1729; strict when the wanted or stored floor is strict).
//  1. Resolve the wanted floor: strict under FIPS 140-3 whatever is
//     configured, else the configured value. Nothing wanted, or no tenant
//     service, is done.
//  2. A stored floor already at the wanted value is done, without waiting.
//  3. On a node that advertises, wait for lifecycle.IsolationFloorFeatures to
//     activate. A refusal from the gate (a feature this binary lacks) ends
//     the start. Under FIPS an activation not seen within the wait is
//     *lifecycle.IsolationFloorUnconfirmedError; otherwise it is logged and
//     the floor write goes on in the background.
//  4. Write the floor through lifecycle.EnsureIsolationFloor within what is
//     left of the wait, required under FIPS.
func (o preBootOrder) run(ctx context.Context) error {
	want, forced := lifecycle.ResolveIsolationFloor(o.configuredFloor, o.fips)
	if o.tenant != nil {
		strict := want == string(tenant.ClusterIsolationPolicyStrict)
		if err := lifecycle.RefuseSharedTenantData(ctx, o.tenant, strict, o.wait); err != nil {
			return err
		}
	}
	if want == "" || o.tenant == nil {
		return nil
	}
	if forced && o.configuredFloor != "" && o.configuredFloor != want {
		slog.Warn("tenant.isolation_policy overridden: FIPS 140-3 mode requires the strict cluster floor",
			slog.String("configured", o.configuredFloor), slog.String("isolation_policy", want))
	}

	deadline := time.Now().Add(o.wait)
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	var stored string
	if reader, ok := o.tenant.(tenant.ClusterIsolationPolicyReader); ok {
		if current, err := reader.ClusterIsolationPolicy(waitCtx); err == nil {
			stored = string(current)
			if stored == want {
				return nil
			}
		}
	}

	if o.gate != nil && o.advertising {
		err := o.gate.WaitActivated(waitCtx, lifecycle.IsolationFloorFeatures()...)
		if err != nil {
			var notActivated *featuregate.NotActivatedError
			if !errors.As(err, &notActivated) {
				return err
			}
			if o.fips {
				return &lifecycle.IsolationFloorUnconfirmedError{Want: want, Current: stored, Cause: err}
			}
			slog.Warn("isolation-floor features not active yet; the floor write goes on in the background",
				slog.Any("missing", notActivated.Missing))
			return lifecycle.EnsureIsolationFloor(ctx, o.tenant, want, false, 0)
		}
	}

	return lifecycle.EnsureIsolationFloor(ctx, o.tenant, want, o.fips, time.Until(deadline))
}
