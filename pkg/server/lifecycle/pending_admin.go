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
	"log/slog"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// completePendingTenantAdmin returns the barrier-ready hook that creates a
// tenant's first admin account from its pending onboarding record.
//
// The completion runs inside the init, unseal or status request that raised
// the hook, before that request answers, so the account exists when an init
// returns and the caller's next request finds it. A completion still running
// when the request's deadline comes answers tenant.ErrTenantAdminPending and
// carries on as the node's work (completeWithin). A completion that fails
// fails a barrier initialization with its own error (tenant.BarrierReadyHook);
// an unseal or status read answers regardless and the next one retries it. A
// tenant whose identity records are still sealed is not a failure: the next
// unseal completes it. The completion runs as the caller -- the context keeps
// the caller's values -- but not on the caller's clock: the barrier operation
// may have spent most of its request's deadline waiting for a raft-isolated
// tenant's groups to elect a leader, so the completion has its own bounds.
//
// A Shamir barrier init asks for one attempt instead
// (tenant.AdminCompletionOnce), on the caller's context: it unseals only its
// own node, so the home group cannot elect a leader until holders have
// unsealed the others, and waiting would hold the init's holder certificates
// past the request that issued them. A home group this node does not lead,
// or identity records still sealed, then answer tenant.ErrTenantAdminPending:
// the record stays and the next unseal, quorum unseal or status read
// completes it.
//
// The completion writes only on the node leading the tenant's home group, so
// it runs once per tenant across the cluster. Elsewhere each attempt defers
// without writing, and the bounded retry keeps checking until the leader has
// removed the record or this node has become the leader, in which case it
// finishes what is still pending. Every write is guarded, so a completion
// that loses a race to another reports success.
func (n *Node) completePendingTenantAdmin(log *slog.Logger) tenant.BarrierReadyHook {
	return func(ctx context.Context, tenantID string, mode tenant.AdminCompletion) error {
		n.emitPendingOnboardAudit(ctx, log, tenantID)
		if (n.PendingAdmins == nil && n.PendingSOs == nil) || n.User == nil || n.Role == nil {
			return nil
		}
		deps := bootstrap.Dependencies{
			Users:         n.User,
			Roles:         n.Role,
			PendingAdmins: n.PendingAdmins,
			PendingSOs:    n.PendingSOs,
			Logger:        log,
			HomeLeader:    nodeHomeLeader{n: n},
			HostClosed:    raftHostClosed,
		}
		if mode == tenant.AdminCompletionOnce {
			done, err := bootstrap.CompletePendingTenantAdminOnce(ctx, tenantID, deps, n.adminCompletionBounds)
			logAdminCompletion(log, tenantID, done, err)
			var deferred *bootstrap.AdminCompletionDeferredError
			if errors.Is(err, tenant.ErrTenantSealed) || errors.As(err, &deferred) {
				return tenant.ErrTenantAdminPending
			}
			// The barrier is already keyed: an attempt the request's deadline
			// cut short leaves the record for the next unseal or status read,
			// as a deferred one does, so the init still answers with its
			// holder certificates instead of failing a committed init.
			if err != nil && ctx.Err() != nil {
				return tenant.ErrTenantAdminPending
			}
			return err
		}
		// The completion outlives the request that started it but not the
		// node: it runs as the node's own work, which Stop cancels, and the
		// request waits for it only until the request's own deadline.
		return n.completeWithin(ctx, log, tenantID, deps)
	}
}

// CompletePendingTenantAdminOnce makes one attempt, on ctx, to write
// tenantID's pending first admin, as the barrier-ready hook does for a Shamir
// init (tenant.AdminCompletionOnce). It is the middleware's
// PendingAdminCompleter: the admin's first request completes an account that
// onboarding has not yet written (go-qrdb#1851). A tenant this node cannot
// complete yet (its barrier sealed, its home group led elsewhere) reports
// tenant.ErrTenantAdminPending.
func (n *Node) CompletePendingTenantAdminOnce(ctx context.Context, tenantID string) error {
	if n.adminCompletion == nil {
		return nil
	}
	return n.adminCompletion(ctx, tenantID, tenant.AdminCompletionOnce)
}

// completeWithin runs bootstrap.CompletePendingTenantAdminWithin for
// tenantID as the node's own work -- the caller's values, its own bounds,
// cancelled by Stop -- and waits for it until ctx ends. A caller whose
// context ends first gets tenant.ErrTenantAdminPending while the completion
// carries on: a raft round slower than the request's deadline must not hold
// the request past the point its transport can still answer it (an HTTP/2
// server resets a stream that outlives its WriteTimeout). A node already
// stopping runs nothing and answers the same.
func (n *Node) completeWithin(ctx context.Context, log *slog.Logger, tenantID string, deps bootstrap.Dependencies) error {
	scoped := context.WithoutCancel(ctx)
	done := make(chan error, 1)
	started := n.work.start(func(nodeCtx context.Context) {
		wctx, cancel := context.WithCancel(scoped)
		defer cancel()
		defer context.AfterFunc(nodeCtx, cancel)()
		ok, err := bootstrap.CompletePendingTenantAdminWithin(wctx, tenantID, deps, n.adminCompletionBounds)
		logAdminCompletion(log, tenantID, ok, err)
		done <- err
	})
	if !started {
		return tenant.ErrTenantAdminPending
	}
	select {
	case err := <-done:
		if errors.Is(err, tenant.ErrTenantSealed) {
			return nil
		}
		return err
	case <-ctx.Done():
		return tenant.ErrTenantAdminPending
	}
}

// emitPendingOnboardAudit files the tenant's kept onboarding record on its
// own trail once the barrier is ready. Only the home-group leader appends
// it, so the record lands once; a refused append leaves it kept for the
// next init, unseal or status read and never fails the barrier operation.
func (n *Node) emitPendingOnboardAudit(ctx context.Context, log *slog.Logger, tenantID string) {
	if n.onboarding == nil || !(nodeHomeLeader{n: n}).LeadsHome(tenantID) {
		return
	}
	if err := n.onboarding.EmitPendingOnboardAudit(ctx, tenantID); err != nil {
		level := slog.LevelWarn
		if errors.Is(err, tenant.ErrTenantSealed) {
			level = slog.LevelDebug
		}
		log.Log(ctx, level, "tenant onboarding audit record not yet on the tenant's trail", "tenant", tenantID, "error", err)
	}
}

// AttachSOPINs gives tenant create the seam a tenant security officer's PIN
// is committed through (firstboot.SOPINSetter): the node's SO authenticator,
// built after the services. Until it is attached, and on a node with no
// tenant onboarding, a create that names an SO is refused.
func (n *Node) AttachSOPINs(pins firstboot.SOPINSetter) {
	if n.onboarding != nil && pins != nil {
		n.onboarding.AttachSOPINs(pins)
	}
}

// SOPINs is the SO PIN seam AttachSOPINs attached, or nil.
func (n *Node) SOPINs() firstboot.SOPINSetter {
	if n.onboarding == nil {
		return nil
	}
	return n.onboarding.SOPINs()
}

// raftHostClosed reports whether err came from a closed Raft host. A closed
// host never reopens -- the node is stopping -- so the barrier-init watcher
// and the pending-admin completion stop on it instead of retrying until the
// shutdown waits them out. It is the go-quicraft check those lean packages
// are handed rather than importing go-quicraft themselves.
func raftHostClosed(err error) bool {
	return errors.Is(err, quicraft.ErrClosed)
}

func logAdminCompletion(log *slog.Logger, tenantID string, done bool, err error) {
	var deferred *bootstrap.AdminCompletionDeferredError
	switch {
	case err == nil && done:
		log.Info("tenant admin account created from its onboarding record",
			slog.String("tenant", tenantID))
	case err == nil:
	case errors.Is(err, tenant.ErrTenantSealed):
		log.Debug("tenant admin completion deferred: identity records still sealed",
			slog.String("tenant", tenantID))
	case errors.As(err, &deferred):
		log.Debug("tenant admin completion left to the tenant home group's leader",
			slog.String("tenant", tenantID))
	case errors.Is(err, context.Canceled):
		log.Debug("tenant admin completion cancelled; it is retried on the next unseal or status read",
			slog.String("tenant", tenantID))
	default:
		log.Error("tenant admin completion failed; it is retried on the next unseal or status read",
			slog.String("tenant", tenantID), slog.Any("error", err))
	}
}

// databaseLeader reports whether this node leads a database's Raft group.
type databaseLeader interface {
	LeadsDatabase(tenantID, db string) bool
}

// homeLeaderEvents tells a handler each tenant whose home group this node has
// become ready to lead (server.RaftBackendFactory).
type homeLeaderEvents interface {
	OnHomeLeaderReady(fn func(tenantID string))
}

// homeLeadershipNotifier runs the barrier-ready hook for a tenant whose home
// group this node now leads (tenant.TenantService).
type homeLeadershipNotifier interface {
	HomeLeadershipGained(ctx context.Context, tenantID string)
}

var (
	_ homeLeaderEvents       = (*server.RaftBackendFactory)(nil)
	_ homeLeadershipNotifier = (*tenant.TenantService)(nil)
)

// databaseLeadership holds a databaseLeader for an atomic.Pointer.
type databaseLeadership struct{ databaseLeader }

// nodeHomeLeader is the bootstrap.HomeLeader of a node: the leader of the
// tenant's home group once AttachTenantHomes has given the node replicated
// homes, and every tenant's only writer until then.
type nodeHomeLeader struct{ n *Node }

func (l nodeHomeLeader) LeadsHome(tenantID string) bool {
	leadership := l.n.homeLeader.Load()
	return leadership == nil || leadership.LeadsDatabase(tenantID, database.TenantHomeName)
}

var _ bootstrap.HomeLeader = nodeHomeLeader{}
