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

package database

import "context"

// KeyspaceReclaimer deletes the data a database owns in a store it SHARES
// with other databases.
//
// The Manager's own teardown reclaims what the database holds on this node's
// filesystem: its configuration directory, its barrier metadata and, when the
// database has a store of its own, that store's files. For a database on the
// shared state machine — the default shape, and the only shape that may exist
// without a barrier — none of its data is there. It lives in the shared
// store under the key prefixes the (tenant, database) pair owns, and removing
// a directory does not touch it (go-qrdb#412). The Manager cannot reclaim it
// itself: the shared store is a replicated state machine several layers above
// pkg/database, which is why this is a seam and not a method.
//
// A collection's catalog entry and documents live in the shared store for
// EVERY database, including one with a dedicated store, because the
// collection surface is served by a single server-wide CollectionServicer
// over the system shard rather than by a per-(tenant, database) view. An
// implementation must therefore reclaim them unconditionally and must not
// short-circuit on "this database had its own store".
//
// Implementations MUST be idempotent. A database whose keyspace is already
// empty is the success case, not a not-found error: Drop reclaims the
// keyspace before it removes the catalog record precisely so that an
// interrupted drop can be completed by re-issuing it, and that retry runs the
// reclamation a second time over whatever the first one finished.
type KeyspaceReclaimer interface {
	// ReclaimDatabaseKeyspace deletes every key, index-catalog entry and
	// vector namespace the (tenantID, database) pair owns in the store
	// serving it, and the scheduled-compaction record the dropped
	// incarnation of the database set there. An empty tenantID means the
	// system tenant, matching tenant.ComposeNamespace.
	//
	// Every delete it proposes carries the guard that the database is still
	// fenced, evaluated by the state machine in the same command as the
	// delete: once the name is created again its marker holds the
	// successor's incarnation, and a reclamation resumed after that -- a
	// drop another drop took over and finished -- deletes nothing, with
	// *DropSupersededError. The guard names the tombstone of claim, the
	// drop's own claim (see FenceDatabaseKeyspace), so a reclamation of a
	// drop another drop has since taken over deletes nothing either.
	//
	// A failure once the deletes have started is *ReclaimStartedError: the
	// drop then stays fenced until it is re-issued. Any other error means
	// nothing was deleted, and the drop is rolled back.
	ReclaimDatabaseKeyspace(ctx context.Context, tenantID, database, incarnation, claim string) error

	// FenceDatabaseKeyspace fences incarnation of the (tenantID, database)
	// database in the Raft group that holds its data, before any of it is
	// reclaimed. Every write to the database carries a guard naming the
	// database's live incarnation, evaluated by the state machine in the
	// same command as the write, and the fence is a value no incarnation
	// matches -- so once this returns no write the fence did not precede can
	// land, including one already proposed. The fence replaces only
	// incarnation, in one compare-and-swap: a marker holding another
	// incarnation is a database created again under the name, and the fence
	// is refused with *DropSupersededError. It must be idempotent: a retried
	// drop fences an already-fenced database.
	//
	// The fence is stamped with claim, the drop's claim on the catalog
	// record: the drop's fencing token in the store as well. A drop that
	// takes another over re-stamps an already-fenced marker with its own
	// claim, so the reclamation and the rollback of the drop it took over,
	// both conditional on that drop's claim, are refused in the state
	// machine (go-qrdb#893).
	FenceDatabaseKeyspace(ctx context.Context, tenantID, database, incarnation, claim string) error

	// UnfenceDatabaseKeyspace makes incarnation the live incarnation of the
	// (tenantID, database) database in the store holding its data. Create
	// calls it with a new incarnation just before the database becomes
	// resolvable -- which is what keeps a handle to an earlier incarnation
	// of the name refused -- and Drop calls it with the database's own
	// incarnation to roll a failed drop back. It must be idempotent, and
	// marking a store that does not exist yet is success.
	//
	// Create passes an empty claim. A rollback passes the failed drop's
	// claim, and the store clears only that claim's fence, in one
	// compare-and-swap applied through Raft: a fence another drop has
	// re-stamped since is that drop's, and the rollback is refused with
	// *DropSupersededError rather than readmitting writes to the keyspace
	// it is reclaiming.
	UnfenceDatabaseKeyspace(ctx context.Context, tenantID, database, incarnation, claim string) error
}

// WithKeyspaceReclaimer sets the KeyspaceReclaimer a Drop uses to reclaim a
// database's data from the shared store. Prefer SetKeyspaceReclaimer in the
// daemon: the Manager is constructed long before the data plane it needs.
func WithKeyspaceReclaimer(r KeyspaceReclaimer) ManagerOption {
	return func(m *Manager) {
		m.reclaimer = r
	}
}

// SetKeyspaceReclaimer sets or replaces the KeyspaceReclaimer used by Drop.
//
// It exists for the same ordering reason SetBarrierManager does: the Manager
// is built from configuration at the very start of boot, while the shared
// state machine that serves a database's keys — and the registry that knows
// which store serves which (tenant, database) pair — only exists much later.
// A daemon wires this in once the data plane is up.
//
// Thread-safety: call it before serving drop requests.
func (m *Manager) SetKeyspaceReclaimer(r KeyspaceReclaimer) {
	m.reclaimer = r
}

// DropFencedHook is called by a drop once the database is fenced -- no
// write, including one already proposed, can land in its keyspace -- and
// before any of its data is reclaimed, so what it reads is the database's
// final state. ctx is the drop's own context.
type DropFencedHook func(ctx context.Context, tenantID, name string)

// SetDropFencedHook installs h on every drop; nil removes it.
func (m *Manager) SetDropFencedHook(h DropFencedHook) {
	if h == nil {
		m.dropFenced.Store(nil)
		return
	}
	m.dropFenced.Store(&h)
}

// runDropFenced calls the installed DropFencedHook, if any.
func (m *Manager) runDropFenced(ctx context.Context, tenantID, name string) {
	if h := m.dropFenced.Load(); h != nil {
		(*h)(ctx, tenantID, name)
	}
}

// KeyspaceReclaimer returns the configured reclaimer, or nil when none is
// wired. A nil reclaimer means Drop reclaims the filesystem only, which is
// correct for a Manager with no shared store behind it (a standalone
// single-database embedding) and a leak for one with (go-qrdb#412) — so the
// daemon asserts on it rather than discovering it later.
func (m *Manager) KeyspaceReclaimer() KeyspaceReclaimer {
	return m.reclaimer
}
