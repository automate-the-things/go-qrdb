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

// IsolationFloorStartLimit bounds the whole wait of a node whose start needs
// the floor (FIPS 140-3 mode) for IsolationFloorFeatures to activate, however
// long the cluster keeps progressing towards the activation. Within it the
// wait ends sooner, after IsolationFloorWait without progress (see
// WaitIsolationFloorActivation).
const IsolationFloorStartLimit = 10 * time.Minute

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
// reads.
func IsolationFloorFeatures() []feature.Feature {
	return []feature.Feature{featuregate.GuardedWrites}
}

// ActivationProgressGate is the part of a feature gate the floor's
// activation wait reads; *featuregate.Gate satisfies it.
type ActivationProgressGate interface {
	// WaitActivated returns nil once every feature is activated, the
	// gate's refusal, or a *featuregate.NotActivatedError when ctx ends.
	WaitActivated(ctx context.Context, features ...feature.Feature) error
	// Progress returns a channel closed at the gate's next change: an
	// activation, a refusal, a member advertising or withdrawing, or a
	// member acknowledging an activation round.
	Progress() <-chan struct{}
}

// IsolationFloorStalledError is the cause a *featuregate.NotActivatedError
// carries when WaitIsolationFloorActivation gave up because the cluster
// made no progress towards the activation for Idle.
type IsolationFloorStalledError struct {
	Idle time.Duration
}

func (e *IsolationFloorStalledError) Error() string {
	return fmt.Sprintf("no activation progress for %v", e.Idle)
}

// WaitIsolationFloorActivation waits for IsolationFloorFeatures to activate
// on gate, for as long as the cluster progresses towards the activation: it
// gives up once idle passes without progress (no member advertising,
// withdrawing or acknowledging, nothing activated), or limit passes in
// total, or ctx ends. A node still joining, or a slow runner, keeps the wait
// going; a member that never comes ends it after idle.
//
// It returns nil once the features are active, the gate's refusal (a
// *featuregate.UnsupportedFeatureError) as is, and otherwise the gate's
// *featuregate.NotActivatedError, whose Cause is an
// *IsolationFloorStalledError when the wait stalled.
func WaitIsolationFloorActivation(ctx context.Context, gate ActivationProgressGate, idle, limit time.Duration) error {
	limitCtx, cancelLimit := context.WithTimeout(ctx, limit)
	defer cancelLimit()
	waitCtx, stop := context.WithCancelCause(limitCtx)
	defer stop(nil)

	// Take the progress signal before the wait starts, so a change between
	// the two is not missed.
	progress := gate.Progress()
	done := make(chan error, 1)
	go func() { done <- gate.WaitActivated(waitCtx, IsolationFloorFeatures()...) }()

	timer := time.NewTimer(idle)
	defer timer.Stop()
	for {
		select {
		case err := <-done:
			return stalledCause(err, waitCtx)
		case <-progress:
			progress = gate.Progress()
			// Reset discards an expiry not yet received (Go 1.23 timers).
			timer.Reset(idle)
		case <-timer.C:
			stop(&IsolationFloorStalledError{Idle: idle})
			return stalledCause(<-done, waitCtx)
		}
	}
}

// stalledCause puts the reason waitCtx ended -- a stall, the limit, or the
// caller's context -- in a *featuregate.NotActivatedError's Cause.
func stalledCause(err error, waitCtx context.Context) error {
	var notActivated *featuregate.NotActivatedError
	if errors.As(err, &notActivated) {
		if cause := context.Cause(waitCtx); cause != nil {
			notActivated.Cause = cause
		}
	}
	return err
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
func EnsureIsolationFloor(ctx context.Context, svc tenant.TenantServicer, want string, required bool, wait time.Duration) error {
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
			// A failed read keeps the floor read last.
			if read, rerr := setter.ClusterIsolationPolicy(ctx); rerr == nil {
				current = read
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
// *feature.NotActiveError: the feature activates later.
func isolationFloorRefused(err error, current tenant.ClusterIsolationPolicy) bool {
	var (
		change  *tenant.IsolationPolicyChangeError
		invalid *tenant.InvalidIsolationPolicyError
	)
	if errors.As(err, &change) {
		return current == tenant.ClusterIsolationPolicyStrict
	}
	return errors.As(err, &invalid)
}
