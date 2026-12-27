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

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ErrTenantBackupInProgress refuses a tenant operation (one on a standalone
// home store, or a proposal on a tenant's own Raft host) while a backup holds
// the node's tenant write fence. It is RETRYABLE: nothing was written, and the
// operation is admitted once the fence is released.
var ErrTenantBackupInProgress = errors.New("server: tenant backup in progress")

// tenantWriteFence holds back every tenant write of a TenantHostRegistry
// while a backup captures the node's units: a held fence refuses each new
// write with ErrTenantBackupInProgress, and taking it waits until every write
// admitted before it has returned. Writes are refused, not held, so a write
// that nests another (a home operation that proposes) cannot deadlock against
// the drain.
type tenantWriteFence struct {
	mu       sync.Mutex
	held     bool
	inflight int
	// idle is closed when inflight next reaches zero; a drain creates it.
	idle chan struct{}
	// released is closed when the held fence is released; a second fence
	// waits on it.
	released chan struct{}
}

// admit admits one tenant write; ok is false while the fence is held. A nil
// fence admits every write.
func (f *tenantWriteFence) admit() (release func(), ok bool) {
	if f == nil {
		return func() {}, true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.held {
		return nil, false
	}
	f.inflight++
	return sync.OnceFunc(f.done), true
}

func (f *tenantWriteFence) done() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inflight--
	if f.inflight == 0 && f.idle != nil {
		close(f.idle)
		f.idle = nil
	}
}

// hold takes the fence: from its return until release no tenant write is
// admitted and none is in flight. It waits for another holder to release
// and for the admitted writes to finish. When ctx ends first, or has already
// ended, it holds nothing. release may be called more than once.
func (f *tenantWriteFence) hold(ctx context.Context) (release func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("take the tenant write fence: %w", err)
	}
	f.mu.Lock()
	for f.held {
		released := f.released
		f.mu.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for the tenant write fence: %w", ctx.Err())
		}
		f.mu.Lock()
	}
	f.held = true
	released := make(chan struct{})
	f.released = released
	var idle chan struct{}
	if f.inflight > 0 {
		if f.idle == nil {
			f.idle = make(chan struct{})
		}
		idle = f.idle
	}
	f.mu.Unlock()

	release = sync.OnceFunc(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.held = false
		f.released = nil
		close(released)
	})
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
			release()
			return nil, fmt.Errorf("wait for the tenant writes in flight: %w", ctx.Err())
		}
	}
	return release, nil
}

// fenceWrites holds every tenant write of the registry -- each tenant's
// standalone home-store operations (AdmitHome) and the proposals on each
// tenant's own Raft host, one started meanwhile included -- until the
// returned release is called, so a backup reads one consistent cut of every
// tenant. New writes are refused with ErrTenantBackupInProgress (retryable)
// while it is held; it returns once the writes admitted before it have
// returned. It covers all tenants or, on an error, none. A nil registry has no
// writes to hold.
//
// A proposal whose caller gave up waiting is no longer in flight, though Raft
// may still commit it: its caller was told the outcome is unknown, and nothing
// it wrote afterwards can depend on it.
//
// It checks no permission: the caller must be authorised for the whole node.
func (r *TenantHostRegistry) fenceWrites(ctx context.Context) (release func(), err error) {
	if r == nil {
		return func() {}, nil
	}
	return r.writes.hold(ctx)
}

// fencedHost is the tenant Host's adapter as its data-plane services see it:
// each proposal is admitted against the registry's tenant write fence.
type fencedHost struct {
	*raftbackend.HostAdapter
	tenantID string
	fence    *tenantWriteFence
}

func (h fencedHost) admit() (func(), error) {
	release, ok := h.fence.admit()
	if !ok {
		return nil, &TenantHostError{TenantID: h.tenantID, Op: "propose", Err: ErrTenantBackupInProgress}
	}
	return release, nil
}

// SyncPropose proposes cmd once the tenant write fence admits it.
func (h fencedHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	release, err := h.admit()
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return h.HostAdapter.SyncPropose(ctx, shardID, cmd)
}

// ProposeWithMode proposes cmd under mode once the tenant write fence
// admits it.
func (h fencedHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	release, err := h.admit()
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return h.HostAdapter.ProposeWithMode(ctx, shardID, cmd, mode)
}
