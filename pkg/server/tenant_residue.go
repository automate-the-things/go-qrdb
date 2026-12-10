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

package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantRuntimeCloser stops what this node runs for one tenant -- its
// IsolationVolume host and its IsolationRaft database shards -- so the
// deleted-tenant reconcile can remove the directories under them. It closes;
// it never purges: which directories may go is the reconcile's decision.
type tenantRuntimeCloser struct {
	hosts *TenantHostRegistry
	raft  *RaftBackendFactory
	// homes closes the tenant's home engine and vector store; nil closes
	// none.
	homes tenantHomeCloser
	// next is a closer the composition wired before this one (the log
	// service's tenant eviction, wired as the services are built); it runs
	// after the runtimes close. nil runs none.
	next tenant.TenantRuntimeCloser
}

// Compile-time check.
var _ tenant.TenantRuntimeCloser = (*tenantRuntimeCloser)(nil)

// NewTenantRuntimeCloser returns the tenant.TenantRuntimeCloser over this
// node's per-tenant runtimes. Either registry may be nil.
func NewTenantRuntimeCloser(hosts *TenantHostRegistry, raft *RaftBackendFactory) tenant.TenantRuntimeCloser {
	return &tenantRuntimeCloser{hosts: hosts, raft: raft}
}

// CloseTenantRuntime closes the tenant's host and every dedicated shard it has
// started here. A tenant with nothing running is the success case.
func (c *tenantRuntimeCloser) CloseTenantRuntime(ctx context.Context, tenantID string) error {
	if c.hosts != nil {
		// Fenced: between this close and the barrier's destruction (or
		// for good when that fails) a request must not rebuild the Host
		// of a tenant being torn down (#1912).
		if err := c.hosts.CloseFenced(tenantID); err != nil {
			return err
		}
	}
	if c.homes != nil {
		// Fenced like the host: a request must not reopen the home of a
		// tenant whose data root is about to be removed.
		if err := c.homes.FenceTenantHome(tenantID); err != nil {
			return err
		}
	}
	if c.raft != nil {
		for _, s := range c.raft.ListOnHost() {
			if s.TenantID != tenantID {
				continue
			}
			if err := c.raft.Close(tenantID, s.Database); err != nil {
				return err
			}
		}
	}
	if c.next != nil {
		return c.next.CloseTenantRuntime(ctx, tenantID)
	}
	return nil
}

// tenantHomeCloser closes one tenant's home engine and vector store
// (TenantInfra): CloseTenantHome for a seal, FenceTenantHome where no
// request may reopen them.
type tenantHomeCloser interface {
	CloseTenantHome(tenantID string) error
	FenceTenantHome(tenantID string) error
}

// TenantRuntimeCloserOption configures the closer WireTenantRuntimeCloser
// wires.
type TenantRuntimeCloserOption func(*tenantRuntimeCloser)

// WithTenantHomeCloser makes the closer close the tenant's home engine and
// vector store (ti.FenceTenantHome) after its host. A nil ti closes none.
func WithTenantHomeCloser(ti *TenantInfra) TenantRuntimeCloserOption {
	return func(c *tenantRuntimeCloser) {
		if ti != nil && (ti.Homes != nil || ti.Vectors != nil) {
			c.homes = ti
		}
	}
}

// WireTenantRuntimeCloser gives svc the runtime closer over hosts and raft, so
// its ReconcileDeletedTenants stops a retired tenant's runtimes before
// removing their directories. A service without the wiring surface is left
// alone. A composition that rebuilds its tenant service in place calls it
// again for each new service.
func WireTenantRuntimeCloser(svc tenant.TenantServicer, hosts *TenantHostRegistry, raft *RaftBackendFactory, opts ...TenantRuntimeCloserOption) {
	w, ok := svc.(tenant.ResidueWiring)
	if !ok {
		return
	}
	c := &tenantRuntimeCloser{hosts: hosts, raft: raft}
	for _, opt := range opts {
		opt(c)
	}
	// A closer wired before this one (the log service's eviction) keeps
	// running after the runtimes close; a runtime closer wired before is
	// replaced, not stacked.
	if g, ok := svc.(interface {
		TenantRuntimeCloser() tenant.TenantRuntimeCloser
	}); ok {
		prior := g.TenantRuntimeCloser()
		if rc, ok := prior.(*tenantRuntimeCloser); ok {
			prior = rc.next
			// A rewiring that names no home closer keeps the one wired
			// before: the homes outlive a rebuilt tenant service.
			if c.homes == nil {
				c.homes = rc.homes
			}
		}
		c.next = prior
	}
	w.SetTenantRuntimeCloser(c)
}

// reconcileDeletedTenantsAtBoot is the boot-time half of the deleted-tenant
// reconcile. It runs BEFORE any per-tenant barrier is restored, so a node that
// missed a delete -- down for maintenance, or not hosting the shard -- reclaims
// the retired tenant's directories and forgets its barrier instead of bringing
// it back.
//
// It does not fail the boot. What it reclaims is disk, never correctness: a
// retired id resolves for nobody whether or not its bytes are still here, and
// the same pass is available on demand as the operator verb. A failure is
// logged with the step that failed, so the operator knows to run it; a pass
// that failed only for some ids still logs what it reclaimed for the rest.
func reconcileDeletedTenantsAtBoot(ctx context.Context, svc tenant.TenantServicer, logger *slog.Logger) {
	// Each attempt runs on its own bounded context, as every startup read
	// does: on the boot's context, which never ends, one raft read that
	// never answers held the boot past the reconcile's budget. Cutting an
	// attempt off is safe. The retry starts only after the attempt has
	// returned, every read the pass makes fails closed, and the records that
	// name a tenant's directories are dropped last, so the retry finds
	// whatever the cut-off attempt left.
	report, err := whenReadIndexReady(ctx, "deleted-tenant reconcile", func(actx context.Context) (*tenant.ReconcileReport, error) {
		return svc.ReconcileDeletedTenants(actx)
	})
	if err != nil {
		logger.Warn("start: deleted-tenant reconcile failed; run the reconcile-deleted-tenants verb to reclaim the residue",
			slog.Any("error", err))
	}
	// A pass that failed for some ids still reports what it did for the rest.
	if report != nil && (len(report.Reclaimed) > 0 || len(report.Skipped) > 0) {
		logger.Info("start: deleted-tenant reconcile",
			slog.Int("inspected", report.Inspected),
			slog.Int("reclaimed", len(report.Reclaimed)),
			slog.Int("skipped", len(report.Skipped)))
	}
}

// whenReadIndexReady runs read, retrying only while a freshly elected leader
// is still inside its ReadIndex warm-up window (quicraft.ErrReadIndexNotReady),
// which resolves as soon as its first entry of the term commits, or while an
// attempt is cut off by its bound. It is a startup read (RunStartupRead) named
// op: read gets each attempt's context, bounded by StartupReadAttemptTimeout.
// Any other error is returned as read returned it; the transient outlasting
// the deadline is a *StartupReadError.
func whenReadIndexReady[T any](ctx context.Context, op string, read func(context.Context) (T, error)) (T, error) {
	const (
		readyDeadline = 15 * time.Second
		retryInterval = 100 * time.Millisecond
	)
	return RunStartupRead(ctx, StartupRead{Op: op, Budget: readyDeadline, Delay: retryInterval}, read)
}
