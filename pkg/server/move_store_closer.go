// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// MoveShardLifecycle is the part of ShardLifecycle a MoveStoreCloser
// drives: which of a tenant's shards are started here, and stopping and
// restarting them.
type MoveShardLifecycle interface {
	Attach(ctx context.Context, tenantID, db string) error
	Close(tenantID, db string) error
	ListStarted() []StartedShard
}

// MoveBarriers is the part of seal.BarrierRegistry a MoveStoreCloser
// drives: closing and reopening one tenant's barrier.
type MoveBarriers interface {
	CloseVolumeTenant(ctx context.Context, tenantID string) error
	ReopenVolumeTenant(ctx context.Context, tenantID string) error
}

// MoveSealedBarriers is a MoveBarriers that reports a tenant barrier left
// sealed by ReopenVolumeTenant (a self-managed tenant awaiting its
// administrator's unseal). OpenTenantStores then attaches nothing: the
// stores attach on that unseal.
type MoveSealedBarriers interface {
	MoveBarriers
	TenantBarrierSealed(tenantID string) bool
}

// MoveTenantHosts is the part of TenantHostRegistry a MoveStoreCloser
// drives for an IsolationVolume tenant: its one Host on this node.
type MoveTenantHosts interface {
	Started(tenantID string) bool
	// HostsTenant reports whether durable tenant metadata says the tenant
	// is an IsolationVolume tenant, whose Host this registry serves.
	HostsTenant(ctx context.Context, tenantID string) (bool, error)
	Attach(ctx context.Context, tenantID string) error
	Close(tenantID string) error
}

// MoveTenantHomes is a barrier tenant's home engine and vector store, kept in
// its pool data root beside any Host. A move closes them with the rest of the
// tenant's stores and keeps them fenced until the reopen: their files are
// copied to the destination root, and a request in between must not reopen
// them on the source. TenantInfra implements it.
type MoveTenantHomes interface {
	FenceTenantStores(tenantID string) error
	UnfenceTenantStores(tenantID string)
}

// fencedCloser is the part of TenantHostRegistry that closes a Host and
// fences its tenant until the next Attach (#1912).
type fencedCloser interface {
	CloseFenced(tenantID string) error
}

// fenceLifter is the part of TenantHostRegistry that lifts a CloseFenced
// fence without building the Host.
type fenceLifter interface {
	Unfence(tenantID string)
}

// closeMoveSourceHost closes the move source's Host, fenced when hosts can
// fence: the key stays in memory until the barrier close, and the fence keeps
// a request from rebuilding the Host on the source directory until the
// reopen's Attach. A close that fails is undone by reattachMoveSourceHost.
func closeMoveSourceHost(hosts MoveTenantHosts, tenantID string) error {
	if f, ok := hosts.(fencedCloser); ok {
		return f.CloseFenced(tenantID)
	}
	return hosts.Close(tenantID)
}

// reattachMoveSourceHost undoes closeMoveSourceHost after the move-source
// close failed: the move ends without handing the tenant over, so the tenant
// serves on this node again. Attach rebuilds the Host and lifts the fence; if
// it fails, the fence is lifted anyway, so the next request rebuilds the Host
// instead of the tenant staying fenced until a restart.
func reattachMoveSourceHost(ctx context.Context, hosts MoveTenantHosts, tenantID string) error {
	err := hosts.Attach(ctx, tenantID)
	if err != nil {
		if u, ok := hosts.(fenceLifter); ok {
			u.Unfence(tenantID)
		}
		return fmt.Errorf("move: re-attach the host of tenant %s after a failed close: %w", tenantID, err)
	}
	return nil
}

// ReplicaCaughtUp reports whether this node's replica of (tenantID, db)
// has caught up with its raft group.
type ReplicaCaughtUp func(ctx context.Context, tenantID, db string) (bool, error)

// DefaultMoveCatchUpPoll is how often OpenTenantStores re-reads a
// reopened replica's catch-up state.
const DefaultMoveCatchUpPoll = 100 * time.Millisecond

// DefaultMoveCatchUpTimeout bounds how long OpenTenantStores waits for one
// reopened replica to catch up before the settle step fails.
const DefaultMoveCatchUpTimeout = 2 * time.Minute

// ErrMoveCatchUpTimeout is returned when a reopened replica has not caught
// up within the catch-up timeout.
var ErrMoveCatchUpTimeout = errors.New("server: reopened replica did not catch up in time")

// MoveStoreCloser is the seal.TenantStoreCloser over this node's shard
// lifecycle, tenant host registry and barrier registry: a tenant-move step
// closes the tenant's shard replicas (or its Host) and barrier on this
// node, and reopens them from the directory the registry then resolves.
type MoveStoreCloser struct {
	shards MoveShardLifecycle
	hosts  MoveTenantHosts
	// homes fences a tenant's home engine and vector store across a move;
	// nil when the node keeps none.
	homes    MoveTenantHomes
	barriers MoveBarriers
	caughtUp ReplicaCaughtUp
	poll     time.Duration
	// localReplicas lists the databases of a tenant that durable placement
	// puts on this node; nil when the node has no placement store.
	localReplicas MoveLocalReplicas
	// catchUpTimeout bounds each replica's catch-up wait.
	catchUpTimeout time.Duration
	// dataDirs rewrites the tenant's database records onto a settled root;
	// nil when the node keeps no database records.
	dataDirs MoveDataDirRelocator
	// snapshots lists a tenant's started shards for RelocateSnapshots; nil
	// when the node runs none.
	snapshots MoveSnapshotShards

	mu         sync.Mutex
	closed     map[string][]string
	closedHost map[string]bool
	// barrierOpen names each closed tenant whose barrier a reopen has
	// already reopened, so a retry does not reopen it twice.
	barrierOpen map[string]bool
	// pending names each tenant whose reopen failed; RetryReopen finishes it.
	pending map[string]bool

	// holdMu guards held apart from mu: the placement reconciler reads the
	// hold while CloseTenantStores holds mu across its shard closes.
	holdMu sync.Mutex
	// held names each tenant whose stores a move step has closed or is
	// closing; the placement reconciler leaves a held tenant alone.
	held map[string]bool
}

// MoveStoreCloserOption configures a MoveStoreCloser.
type MoveStoreCloserOption func(*MoveStoreCloser)

// WithMoveTenantHosts sets the IsolationVolume host registry a move closes
// and reopens a volume tenant's Host through. A nil hosts is ignored.
func WithMoveTenantHosts(hosts MoveTenantHosts) MoveStoreCloserOption {
	return func(c *MoveStoreCloser) {
		if hosts != nil {
			c.hosts = hosts
		}
	}
}

// WithMoveTenantHomes has the closer fence a tenant's home engine and vector
// store with its other stores, and lift the fence on its reopen.
func WithMoveTenantHomes(homes MoveTenantHomes) MoveStoreCloserOption {
	return func(c *MoveStoreCloser) {
		if homes != nil {
			c.homes = homes
		}
	}
}

// MoveLocalReplicas returns the databases of tenantID with a replica on this
// node, sorted, as durable placement records them. It covers the replicas the
// shard reconciler has not started yet, and a step resumed by a fresh process
// that never closed the tenant's stores.
type MoveLocalReplicas func(ctx context.Context, tenantID string) ([]string, error)

// WithMoveLocalReplicas makes CloseTenantStores and OpenTenantStores take the
// tenant's local replicas from durable placement as well as from the started
// shards. A nil f leaves the closer on the started shards alone.
func WithMoveLocalReplicas(f MoveLocalReplicas) MoveStoreCloserOption {
	return func(c *MoveStoreCloser) {
		if f != nil {
			c.localReplicas = f
		}
	}
}

// WithMoveCatchUpTimeout bounds how long OpenTenantStores waits for each
// reopened replica to catch up; a non-positive timeout keeps
// DefaultMoveCatchUpTimeout.
func WithMoveCatchUpTimeout(timeout time.Duration) MoveStoreCloserOption {
	return func(c *MoveStoreCloser) {
		if timeout > 0 {
			c.catchUpTimeout = timeout
		}
	}
}

// MoveDataDirRelocator rewrites a tenant's database records whose data
// directory lies under fromRoot onto the same path under toRoot.
type MoveDataDirRelocator interface {
	RelocateTenantDataDirs(ctx context.Context, tenantID, fromRoot, toRoot string) error
}

// WithMoveDataDirRelocator sets the relocator a settle rewrites the tenant's
// database records with; nil keeps none.
func WithMoveDataDirRelocator(r MoveDataDirRelocator) MoveStoreCloserOption {
	return func(c *MoveStoreCloser) { c.dataDirs = r }
}

// RelocateTenantDataDirs rewrites the tenant's database records from fromRoot
// onto toRoot; with no relocator set it does nothing.
func (c *MoveStoreCloser) RelocateTenantDataDirs(ctx context.Context, tenantID, fromRoot, toRoot string) error {
	if c.dataDirs == nil {
		return nil
	}
	if err := c.dataDirs.RelocateTenantDataDirs(ctx, tenantID, fromRoot, toRoot); err != nil {
		return fmt.Errorf("move: relocate the database records of tenant %s: %w", tenantID, err)
	}
	return nil
}

// NewMoveStoreCloser returns the closer over shards and barriers. shards
// may be nil on a node with no IsolationRaft factory; caughtUp may be nil
// when every started replica counts as caught up (a node with no shard
// group, such as the embedded node). A non-positive poll uses
// DefaultMoveCatchUpPoll.
func NewMoveStoreCloser(shards MoveShardLifecycle, barriers MoveBarriers, caughtUp ReplicaCaughtUp, poll time.Duration, opts ...MoveStoreCloserOption) (*MoveStoreCloser, error) {
	if barriers == nil {
		return nil, errors.New("server: move store closer needs a barrier registry")
	}
	if poll <= 0 {
		poll = DefaultMoveCatchUpPoll
	}
	c := &MoveStoreCloser{shards: shards, barriers: barriers, caughtUp: caughtUp, poll: poll,
		catchUpTimeout: DefaultMoveCatchUpTimeout,
		closed:         map[string][]string{}, closedHost: map[string]bool{}}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// CloseTenantStores stops every shard of tenantID started on this node and
// its Host, then closes its barrier, and remembers what it stopped for the
// reopen. With WithMoveLocalReplicas it also records every replica durable
// placement puts on this node, started or not, so the reopen starts and
// catches up a replica the shard reconciler had not started yet; a placement
// lookup error fails the close.
func (c *MoveStoreCloser) CloseTenantStores(ctx context.Context, tenantID string) (err error) {
	c.hold(tenantID)
	hostClosed := false
	homeFenced := false
	defer func() {
		if err != nil {
			// A failed close hands nothing over: the home serves on the
			// source again.
			if homeFenced {
				c.homes.UnfenceTenantStores(tenantID)
			}
			// A close that failed after the Host closed (the Host close
			// itself, or the barrier close after it) hands nothing over:
			// the barrier is still registered, so the uncopied abort sees
			// the tenant open and skips its reopen, and the fence
			// CloseFenced set would outlive the move until a restart.
			// Re-attach the Host on the root it served from, before the
			// hold is released (#1921).
			if hostClosed {
				if rerr := reattachMoveSourceHost(ctx, c.hosts, tenantID); rerr != nil {
					err = errors.Join(err, rerr)
				} else {
					c.mu.Lock()
					delete(c.closedHost, tenantID)
					c.mu.Unlock()
				}
			}
			// A failed close leaves the tenant to the reconciler again.
			c.release(tenantID)
		}
	}()
	var placed []string
	if c.localReplicas != nil && c.shards != nil {
		placed, err = c.localReplicas(ctx, tenantID)
		if err != nil {
			return fmt.Errorf("move: list local replicas of tenant %s: %w", tenantID, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	dbs := append([]string(nil), c.closed[tenantID]...)
	// A placed replica the shard reconciler has not started yet has nothing
	// to close, but the reopen must start it and wait for its catch-up.
	for _, db := range placed {
		dbs = appendUnique(dbs, db)
	}
	if c.shards != nil {
		// ListStarted carries no order: close the tenant's started
		// shards in database name order, so closes are deterministic.
		var started []string
		for _, s := range c.shards.ListStarted() {
			if s.TenantID == tenantID {
				started = appendUnique(started, s.Database)
			}
		}
		sort.Strings(started)
		for _, db := range started {
			if err := c.shards.Close(tenantID, db); err != nil {
				return err
			}
			dbs = appendUnique(dbs, db)
		}
	}
	sort.Strings(dbs)
	c.closed[tenantID] = dbs
	if c.hosts != nil && c.hosts.Started(tenantID) {
		hostClosed = true
		if err := closeMoveSourceHost(c.hosts, tenantID); err != nil {
			return err
		}
		c.closedHost[tenantID] = true
	}
	if c.homes != nil {
		// The home and vector store close before their barrier does, and
		// stay fenced: a request while the move holds the tenant must not
		// reopen them on the source root.
		homeFenced = true
		if err := c.homes.FenceTenantStores(tenantID); err != nil {
			return fmt.Errorf("move: close the home of tenant %s: %w", tenantID, err)
		}
	}
	if err := c.barriers.CloseVolumeTenant(ctx, tenantID); err != nil {
		return err
	}
	// A fresh close supersedes a pending reopen: the next OpenTenantStores
	// reopens the barrier again.
	delete(c.barrierOpen, tenantID)
	delete(c.pending, tenantID)
	return nil
}

// HoldsTenant reports whether a move step holds tenantID's stores: from the
// start of CloseTenantStores until OpenTenantStores returns. The placement
// reconciler neither re-attaches a held tenant's shards nor registers its
// barrier shell, so nothing reopens the tenant's directory mid-move.
func (c *MoveStoreCloser) HoldsTenant(tenantID string) bool {
	c.holdMu.Lock()
	defer c.holdMu.Unlock()
	return c.held[tenantID]
}

func (c *MoveStoreCloser) hold(tenantID string) {
	c.holdMu.Lock()
	defer c.holdMu.Unlock()
	if c.held == nil {
		c.held = map[string]bool{}
	}
	c.held[tenantID] = true
}

func (c *MoveStoreCloser) release(tenantID string) {
	c.holdMu.Lock()
	defer c.holdMu.Unlock()
	delete(c.held, tenantID)
}

// tryHold holds tenantID unless something already holds it.
func (c *MoveStoreCloser) tryHold(tenantID string) bool {
	c.holdMu.Lock()
	defer c.holdMu.Unlock()
	if c.held[tenantID] {
		return false
	}
	if c.held == nil {
		c.held = map[string]bool{}
	}
	c.held[tenantID] = true
	return true
}

// OpenTenantStores reopens tenantID's barrier, restarts the shards and Host
// CloseTenantStores stopped, and returns once each shard reports caught up
// or ctx ends. A step resumed by a fresh process (no close on record) takes
// its shards from durable placement (WithMoveLocalReplicas), so the settle
// still waits for every local replica before the step is released.
func (c *MoveStoreCloser) OpenTenantStores(ctx context.Context, tenantID string) error {
	// Released on every return: a failed reopen leaves the tenant pending,
	// and RetryReopen (driven by the move worker's tick) finishes it. The
	// tenant stays unserved meanwhile because its barrier or stores are
	// closed, not because of the hold.
	defer c.release(tenantID)
	return c.reopen(ctx, tenantID)
}

// reopen runs the reopen path for tenantID idempotently: the barrier is
// reopened once per close, a Host or shard already started is not attached
// again, and every shard waits for its replica to catch up. Any failure
// marks the tenant pending a reopen; success clears every record of the
// close. A tenant with no close record (a step resumed after a restart)
// takes its shards from durable placement when WithMoveLocalReplicas is set;
// a lookup error leaves it pending too.
func (c *MoveStoreCloser) reopen(ctx context.Context, tenantID string) error {
	c.mu.Lock()
	dbs, recorded := c.closed[tenantID]
	dbs = append([]string(nil), dbs...)
	host, hostRecorded := c.closedHost[tenantID]
	barrierOpen := c.barrierOpen[tenantID]
	c.mu.Unlock()
	fail := func(err error) error {
		c.mu.Lock()
		if c.pending == nil {
			c.pending = map[string]bool{}
		}
		c.pending[tenantID] = true
		c.mu.Unlock()
		return err
	}
	if !recorded && !hostRecorded && c.localReplicas != nil && c.shards != nil {
		placed, err := c.localReplicas(ctx, tenantID)
		if err != nil {
			return fail(fmt.Errorf("move: list local replicas of tenant %s: %w", tenantID, err))
		}
		dbs = append([]string(nil), placed...)
	}
	// Attach and await the stores in database name order, so a reopen is
	// deterministic whatever order the replica lookup returned.
	sort.Strings(dbs)
	if !recorded && !hostRecorded && c.hosts != nil {
		// No close record survives a restart: the tenant metadata says
		// whether this tenant's stores include a volume tenant Host.
		hosted, err := c.hosts.HostsTenant(ctx, tenantID)
		if err != nil {
			return fail(fmt.Errorf("move: resolve the host of tenant %s: %w", tenantID, err))
		}
		if hosted {
			// A Host started before this reopen (at boot) was built from the
			// root the assignment named, not the authoritative one: rebuild it.
			if c.hosts.Started(tenantID) {
				if err := c.hosts.Close(tenantID); err != nil {
					return fail(err)
				}
				if err := c.barriers.CloseVolumeTenant(ctx, tenantID); err != nil {
					return fail(err)
				}
				barrierOpen = false
			}
			c.mu.Lock()
			if c.closedHost == nil {
				c.closedHost = map[string]bool{}
			}
			c.closedHost[tenantID] = true
			c.mu.Unlock()
		}
		host = hosted
	}
	if !barrierOpen {
		if err := c.barriers.ReopenVolumeTenant(ctx, tenantID); err != nil {
			return fail(err)
		}
		c.mu.Lock()
		if c.barrierOpen == nil {
			c.barrierOpen = map[string]bool{}
		}
		c.barrierOpen[tenantID] = true
		c.mu.Unlock()
	}
	if sr, ok := c.barriers.(MoveSealedBarriers); ok && sr.TenantBarrierSealed(tenantID) {
		// A self-managed barrier stays sealed until its administrator
		// unseals it, and Attach refuses a sealed barrier: the replica is
		// not serving and has not caught up, so the reopen is not done.
		// It stays pending with its closed stores recorded (and the
		// barrier marked reopened), and the next reopen, once the barrier
		// serves, attaches them and awaits their catch-up; the move step
		// that called it keeps settling until then.
		return fail(&volume.TenantSealedError{TenantID: tenantID})
	}
	if c.homes != nil {
		// The home and vector store reopen on their next request, from
		// the root the tenant now serves from.
		c.homes.UnfenceTenantStores(tenantID)
	}
	if host && !c.hosts.Started(tenantID) {
		if err := c.hosts.Attach(ctx, tenantID); err != nil {
			return fail(err)
		}
	}
	started := map[string]bool{}
	if c.shards != nil && len(dbs) > 0 {
		for _, s := range c.shards.ListStarted() {
			if s.TenantID == tenantID {
				started[s.Database] = true
			}
		}
	}
	for _, db := range dbs {
		if started[db] {
			continue
		}
		if err := c.shards.Attach(ctx, tenantID, db); err != nil {
			if c.shardStarted(tenantID, db) {
				// The shard reconciler started it meanwhile.
				continue
			}
			return fail(err)
		}
	}
	for _, db := range dbs {
		if err := c.awaitCaughtUp(ctx, tenantID, db); err != nil {
			return fail(err)
		}
	}
	c.finishReopen(tenantID)
	return nil
}

// shardStarted reports whether the shard of tenantID's database db is
// started on this node.
func (c *MoveStoreCloser) shardStarted(tenantID, db string) bool {
	if c.shards == nil {
		return false
	}
	for _, s := range c.shards.ListStarted() {
		if s.TenantID == tenantID && s.Database == db {
			return true
		}
	}
	return false
}

// finishReopen forgets tenantID's close once its stores serve again.
func (c *MoveStoreCloser) finishReopen(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.closed, tenantID)
	delete(c.closedHost, tenantID)
	delete(c.barrierOpen, tenantID)
	delete(c.pending, tenantID)
}

// PendingReopen lists, sorted, each tenant whose last reopen failed and
// has not been retried to success.
func (c *MoveStoreCloser) PendingReopen() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.pending))
	for id := range c.pending {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// RetryReopen reruns the reopen path for a tenant PendingReopen lists. It
// does nothing for a tenant not pending, or one a move step holds (that
// step owns the stores). A self-managed tenant whose barrier is still
// sealed answers *volume.TenantSealedError and stays pending; the retry
// after its administrator's unseal attaches its stores and awaits their
// catch-up.
func (c *MoveStoreCloser) RetryReopen(ctx context.Context, tenantID string) error {
	c.mu.Lock()
	pending := c.pending[tenantID]
	c.mu.Unlock()
	if !pending || !c.tryHold(tenantID) {
		return nil
	}
	defer c.release(tenantID)
	return c.reopen(ctx, tenantID)
}

func (c *MoveStoreCloser) awaitCaughtUp(ctx context.Context, tenantID, db string) error {
	if c.caughtUp == nil {
		return nil
	}
	deadline := time.NewTimer(c.catchUpTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(c.poll)
	defer ticker.Stop()
	for {
		ok, err := c.caughtUp(ctx, tenantID, db)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("%w: tenant %s database %s after %s", ErrMoveCatchUpTimeout, tenantID, db, c.catchUpTimeout)
		case <-ticker.C:
		}
	}
}

func appendUnique(s []string, v string) []string {
	for _, e := range s {
		if e == v {
			return s
		}
	}
	return append(s, v)
}
