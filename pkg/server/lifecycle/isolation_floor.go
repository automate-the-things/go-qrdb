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
	"fmt"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// IsolationFloorWait bounds how long a node's start waits to confirm the
// cluster isolation floor: the activation of IsolationFloorFeatures and the
// floor write together. A Raft node may not see a leader, or every member's
// advertisement, at once.
const IsolationFloorWait = 30 * time.Second

// isolationFloorRetry spaces the floor write attempts. A variable so the
// package's tests can shorten it.
var isolationFloorRetry = 250 * time.Millisecond

// isolationFloorSetter is the part of a tenant service that reads and
// raises the cluster isolation-policy floor. Both tenant service
// implementations satisfy it.
type isolationFloorSetter interface {
	tenant.ClusterIsolationPolicyReader
	SetClusterIsolationPolicy(ctx context.Context, next tenant.ClusterIsolationPolicy) error
}

// IsolationFloorUnconfirmedError is returned when a node that must hold the
// cluster isolation floor at Want (a node in FIPS 140-3 mode, which forces
// strict) cannot confirm it within the start bound. The node refuses to
// start. Current is the floor last read from the store ("" for unset) and
// Cause the last reason: a setter error, or a
// *featuregate.NotActivatedError naming the features still inactive.
type IsolationFloorUnconfirmedError struct {
	Want    string
	Current string
	Cause   error
}

func (e *IsolationFloorUnconfirmedError) Error() string {
	current := e.Current
	if current == "" {
		current = "unset"
	}
	return fmt.Sprintf("cluster isolation floor %q not confirmed (stored floor: %s): %v", e.Want, current, e.Cause)
}

// Unwrap returns the last reason the floor was not confirmed.
func (e *IsolationFloorUnconfirmedError) Unwrap() error { return e.Cause }

// IsolationFloorFeatures returns the cluster features that must be active
// before the isolation floor changes. It is the one list the start-up wait
// reads, for a configured floor and a FIPS floor alike: guarded writes, so a
// tightening is fenced, and strict isolation, so no member that cannot
// enforce a strict floor is serving when one is first written.
func IsolationFloorFeatures() []feature.Feature {
	return []feature.Feature{featuregate.GuardedWrites, featuregate.StrictIsolation}
}

// isolationFloorRequired returns the activation check
// tenant.WithIsolationFloorGate takes, in the shape of tenantUndoRequired: nil
// (nothing gated) without a host or on a host that negotiates no features; a
// check that always passes on a standalone host, the only member of its
// cluster; otherwise a check that names the first feature of
// IsolationFloorFeatures the cluster has not activated. FIPS mode is not
// exempt.
func isolationFloorRequired(host service.Host) func() error {
	if host == nil {
		return nil
	}
	if standaloneHost(host) {
		return func() error { return nil }
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return nil
	}
	return func() error {
		for _, f := range IsolationFloorFeatures() {
			if !gated.FeatureEnabled(0, f) {
				return &feature.NotActiveError{Feature: f}
			}
		}
		return nil
	}
}

// ResolveIsolationFloor returns the floor a node wants: strict, forced,
// in FIPS 140-3 mode whatever is configured; otherwise the configured
// tenant.isolation_policy ("" for none).
func ResolveIsolationFloor(configured string, fips bool) (want string, forced bool) {
	if fips {
		return string(tenant.ClusterIsolationPolicyStrict), true
	}
	return configured, false
}

// EnsureIsolationFloor raises the cluster isolation-policy floor to want
// through svc. An empty want does nothing. Writes are retried every
// isolationFloorRetry until wait runs out: a Raft node may not see a
// leader yet, and a *feature.NotActiveError is never final. A refusal (the
// floor is already strict, or want is not a valid value) is final.
//
// required false: a service without a floor setter is logged and skipped,
// and a floor not applied within wait is retried in the background, bound
// to ctx; the call returns nil. required true (FIPS 140-3 mode): nothing
// goes to the background; a floor not confirmed within wait, a refusal
// that leaves the floor elsewhere, and a service without a floor setter
// return *IsolationFloorUnconfirmedError.
func EnsureIsolationFloor(ctx context.Context, svc any, want string, required bool, wait time.Duration) error {
	if want == "" {
		return nil
	}
	setter, ok := svc.(isolationFloorSetter)
	if !ok {
		if required {
			return &IsolationFloorUnconfirmedError{
				Want:  want,
				Cause: fmt.Errorf("tenant service %T cannot set the cluster isolation floor", svc),
			}
		}
		slog.Warn("tenant.isolation_policy ignored: the tenant service cannot set the cluster floor",
			slog.String("isolation_policy", want))
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	done, current, err := setIsolationFloor(waitCtx, setter, tenant.ClusterIsolationPolicy(want))
	if required {
		if done && err == nil {
			return nil
		}
		return &IsolationFloorUnconfirmedError{Want: want, Current: string(current), Cause: err}
	}
	if done || ctx.Err() != nil {
		return nil
	}
	slog.Warn("tenant.isolation_policy not applied yet; still trying in the background",
		slog.String("isolation_policy", want))
	go func() {
		done, current, err := setIsolationFloor(ctx, setter, tenant.ClusterIsolationPolicy(want))
		if done && err != nil {
			slog.Warn("tenant.isolation_policy refused in the background; the stored cluster floor stands",
				slog.String("isolation_policy", want), slog.String("stored", string(current)), slog.Any("error", err))
		}
	}()
	return nil
}

// setIsolationFloor writes want until it holds or is refused for good, or
// ctx ends. done is true when the floor holds want (err nil) or the write
// was refused (lastErr the refusal); false when ctx ended first, with
// lastErr the last write error made before ctx ended (the one ctx cut
// short only when there was none before it). current is the floor last
// read after a failed write.
func setIsolationFloor(ctx context.Context, setter isolationFloorSetter, want tenant.ClusterIsolationPolicy) (done bool, current tenant.ClusterIsolationPolicy, lastErr error) {
	for {
		err := setter.SetClusterIsolationPolicy(ctx, want)
		if err != nil {
			// A concurrent setter -- another node applying the same
			// configuration -- wins the race as a refused transition; what
			// the floor holds afterwards says whether this one was refused.
			// A failed read keeps the floor read last, except a stored
			// value the read refuses as invalid: that value is the floor.
			var invalid *tenant.InvalidIsolationPolicyError
			read, rerr := setter.ClusterIsolationPolicy(ctx)
			switch {
			case rerr == nil:
				current = read
			case errors.As(rerr, &invalid):
				current = tenant.ClusterIsolationPolicy(invalid.Value)
			}
			if current == want {
				err = nil
			}
		}
		if err == nil {
			slog.Info("cluster isolation-policy floor applied", slog.String("isolation_policy", string(want)))
			return true, want, nil
		}
		if isolationFloorRefused(err, current) {
			slog.Warn("tenant.isolation_policy refused; the stored cluster floor stands",
				slog.String("isolation_policy", string(want)), slog.Any("error", err))
			return true, current, err
		}
		// A write cut short by the end of ctx says only that the time ran
		// out; the failure before it says why the floor was not set.
		if ctx.Err() == nil || lastErr == nil {
			lastErr = err
		}
		slog.Debug("cluster isolation-policy floor not applied; retrying", slog.Any("error", err))
		select {
		case <-ctx.Done():
			return false, current, lastErr
		case <-time.After(isolationFloorRetry):
		}
	}
}

// isolationFloorRefused reports whether err is a final refusal of the
// floor write rather than a transient failure: an invalid value, or a
// transition refused while the stored floor is already strict. A refused
// transition from a weaker floor is a lost race and is retried, as is a
// *feature.NotActiveError: the feature activates later. A refusal on a
// tenant's data (NodeKeyLogsError, SystemAuditRouteError) is final for
// this start.
func isolationFloorRefused(err error, current tenant.ClusterIsolationPolicy) bool {
	var (
		change   *tenant.IsolationPolicyChangeError
		invalid  *tenant.InvalidIsolationPolicyError
		nodeLogs *tenant.NodeKeyLogsError
		sysAudit *tenant.SystemAuditRouteError
	)
	if errors.As(err, &change) {
		return current == tenant.ClusterIsolationPolicyStrict
	}
	// A tenant's data on a node-keyed log, or its audit chain on the
	// system shard, refuses a strict floor until an operator moves the
	// data: the same attempt again meets the same data. Retrying would
	// only write another tightening marker and isolation epoch each time,
	// fencing the tenant's valid shared-store writes for nothing.
	if errors.As(err, &nodeLogs) || errors.As(err, &sysAudit) {
		return true
	}
	return errors.As(err, &invalid)
}
