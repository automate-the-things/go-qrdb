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

// Package rowlock is the replicated row-lock table behind SQL's
// SELECT ... FOR UPDATE / FOR SHARE and pessimistic concurrency mode.
//
// The lock table is a set of ordinary records in a database's own store,
// under the internal prefix "__sys:rowlock/", composed from primitives the
// store already has -- no new Raft command:
//
//	lock table = lease (holder liveness) + CAS transaction (enqueue)
//	           + create revision (FIFO order) + watch (wake-up)
//
// Every lock request, granted or waiting, is exactly one record keyed by the
// locked key, the requesting Owner and the mode, and bound to the owner's
// lease. A request's place in its key's queue is the record's create
// revision, which Raft assigns in commit order, so the queue is FIFO and the
// same on every replica. A request is granted when every earlier record on its
// key that belongs to a different owner is compatible with it; because
// records are only appended or deleted, a grant can never be taken back.
//
// The lease belongs to the client session (Session), not to the
// transaction: the owners of a session's successive transactions bind their
// records to one lease the session renews, so a transaction neither grants
// nor revokes one. Releasing an owner deletes its own records; if that
// fails, the session revokes the lease, which deletes every record bound to
// it -- and which is also exactly what lease expiry does when the session's
// process dies.
//
// Deadlocks are detected by the requester, right after it enqueues and before
// it waits, from a linearizable read of the lock table: edges are only ever
// created by an enqueue, so the request that closes a cycle is the newest one
// in it, and it is the victim. An older request on the cycle whose check runs
// late enough to find the cycle too waits for that victim to release: each
// cycle has exactly one victim.
//
// The package locks opaque keys and knows nothing about SQL; pkg/sql/provider
// decides which keys a statement locks. See docs/row-locking/.
package rowlock
