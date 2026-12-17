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
	// wait bounds the activation wait and the floor write together outside
	// FIPS mode. Under FIPS it bounds the floor write, and the activation
	// wait ends after wait without progress (see
	// lifecycle.WaitIsolationFloorActivation).
	wait time.Duration
	// limit bounds the whole activation wait under FIPS; zero is
	// lifecycle.IsolationFloorStartLimit.
	limit time.Duration
}

// startLimit is o.limit, or lifecycle.IsolationFloorStartLimit when unset.
func (o preBootOrder) startLimit() time.Duration {
	if o.limit > 0 {
		return o.limit
	}
	return lifecycle.IsolationFloorStartLimit
}

// run settles the cluster isolation floor:
//
//  1. Resolve the wanted floor: strict under FIPS 140-3 whatever is
//     configured, else the configured value. Nothing wanted, or no tenant
//     service, is done.
//  2. A stored floor already at the wanted value is done, without waiting.
//  3. On a node that advertises, wait for lifecycle.IsolationFloorFeatures to
//     activate. A refusal from the gate (a feature this binary lacks) ends
//     the start. Under FIPS the wait lasts while the cluster progresses
//     towards the activation (lifecycle.WaitIsolationFloorActivation: the
//     wait without progress, the start limit in total), and an activation
//     not seen is *lifecycle.IsolationFloorUnconfirmedError; otherwise the
//     wait is bounded by the wait, and an activation not seen within it is
//     logged and the floor write goes on in the background.
//  4. Write the floor through lifecycle.EnsureIsolationFloor within what is
//     left of the wait (under FIPS, the wait from the activation), required
//     under FIPS.
func (o preBootOrder) run(ctx context.Context) error {
	want, forced := lifecycle.ResolveIsolationFloor(o.configuredFloor, o.fips)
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
		var err error
		if o.fips {
			// The node serves nothing until the floor is confirmed, so it
			// waits for the activation as long as the cluster progresses
			// towards it -- members still joining, a slow runner -- and
			// gives up only after o.wait without progress, or the limit.
			// The floor write then has o.wait of its own.
			err = lifecycle.WaitIsolationFloorActivation(ctx, o.gate, o.wait, o.startLimit())
			deadline = time.Now().Add(o.wait)
		} else {
			err = o.gate.WaitActivated(waitCtx, lifecycle.IsolationFloorFeatures()...)
		}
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
