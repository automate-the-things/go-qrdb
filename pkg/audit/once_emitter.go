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

package audit

import (
	"context"
	"time"
)

// OnceEmitter is a trail that can append an event idempotently: EmitOnce
// appends ev unless the trail already holds an event of the same tenant,
// resource and action whose Attributes[attr] equals ev's, and decides that
// under the same lock as the append. Two writers racing to record the same
// keyed event -- a claim holder whose lease expired and the pass that took
// it over -- therefore leave exactly one (go-qrdb#1783). An existing match
// is reported (appended false, err nil) only once it is durable: a trail that
// syncs its writes syncs before answering, and returns the sync's error
// otherwise, so a caller never counts an unsynced event as delivered.
type OnceEmitter interface {
	EmitOnce(ctx context.Context, ev AuditEvent, attr string) (appended bool, err error)
}

// sameKeyedEvent reports whether have records the same keyed event as want.
func sameKeyedEvent(have, want AuditEvent, attr string) bool {
	if have.TenantID != want.TenantID || have.Resource != want.Resource || have.Action != want.Action {
		return false
	}
	w, ok := want.Attributes[attr].(string)
	if !ok || w == "" {
		return false
	}
	h, _ := have.Attributes[attr].(string)
	return h == w
}

// EmitOnce appends ev unless the buffer already holds the same keyed event.
func (r *RingBuffer) EmitOnce(_ context.Context, ev AuditEvent, attr string) (bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < r.count; i++ {
		if sameKeyedEvent(r.buf[(r.head+i)%r.capacity], ev, attr) {
			return false, nil
		}
	}
	r.appendLocked(ev)
	return true, nil
}

// EmitOnce appends ev unless the retained rotation set -- the archives and
// the active file -- already holds the same keyed event.
//
// The ARCHIVES are scanned WITHOUT the writer's lock (go-qrdb#1972): they are
// immutable once renamed, and a trail can hold many of them, so scanning them
// under l.mu stalled every Emit of the node -- every authorized request --
// behind one EmitOnce's walk of the whole retained trail. The rotation
// sequence read before the listing tells whether the set moved meanwhile:
// when it did (or a rotation was mid-stride), the archives are scanned again
// under the lock. The ACTIVE file is scanned under the lock, together with the
// append, so no other Emit or EmitOnce of this logger can interleave between
// the decision and the append, and two writers racing to record the same
// keyed event still leave exactly one.
//
// A match in the active file is reported only once the file is synced (with
// syncPerWrite): a line an earlier append wrote but whose fsync failed is
// readable without being durable, and after such a failure the sync is the
// recovery's fsync of a fresh descriptor (see recoverPoisoned). A match in an
// archive needs no sync, because rotate syncs the file before renaming it.
func (l *ChainFileLogger) EmitOnce(_ context.Context, ev AuditEvent, attr string) (bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	f := Filter{TenantID: ev.TenantID, Resource: ev.Resource, Action: ev.Action}

	seq := l.rotations.Load()
	archived, archErr := l.archivesHold(ev, attr, f)

	l.mu.Lock()
	defer l.mu.Unlock()
	if seq%2 == 1 || l.rotations.Load() != seq {
		archived, archErr = l.archivesHold(ev, attr, f)
	}
	if archErr != nil {
		return false, &WriteError{Backend: l.path, Err: archErr}
	}
	if archived {
		return false, nil
	}

	// Rewrite what a failed fsync may have lost BEFORE looking for the
	// event: an event whose fsync failed can be missing from the file until
	// recovery puts it back, and a scan that misses it would append it a
	// second time behind the rewrite. A recovery that succeeds has just
	// fsynced the file, so a match below needs no second sync.
	recovered := l.poisoned
	if err := l.recoverPoisoned(); err != nil {
		return false, &WriteError{Backend: l.path, Err: err}
	}

	have, err := l.scanPath(l.path, f)
	if err != nil {
		return false, &WriteError{Backend: l.path, Err: err}
	}
	for _, h := range have {
		if !sameKeyedEvent(h, ev, attr) {
			continue
		}
		if l.syncPerWrite && !recovered {
			if err := l.syncActive(); err != nil {
				return false, &WriteError{Backend: l.path, Err: err}
			}
		}
		return false, nil
	}
	if err := l.emitLocked(ev); err != nil {
		return false, err
	}
	return true, nil
}

// archivesHold reports whether a rotation archive of the trail holds the
// same keyed event as ev. It reads only immutable archives and the directory
// listing, so it needs no lock; see EmitOnce for how a rotation during it is
// handled.
func (l *ChainFileLogger) archivesHold(ev AuditEvent, attr string, f Filter) (bool, error) {
	paths, _, err := rotationSetFiles(l.dir, l.path)
	if err != nil {
		return false, err
	}
	for _, p := range paths {
		if p == l.path {
			continue
		}
		have, err := l.scanPath(p, f)
		if err != nil {
			return false, err
		}
		for _, h := range have {
			if sameKeyedEvent(h, ev, attr) {
				return true, nil
			}
		}
	}
	return false, nil
}

// scanPath reads the events matching f from one file of the trail, through
// the scanFunc seam when one is installed.
func (l *ChainFileLogger) scanPath(path string, f Filter) ([]AuditEvent, error) {
	if l.scanFunc != nil {
		return l.scanFunc(path, f)
	}
	return scanFile(l.dir, path, f)
}

// syncActive makes the active file durable before EmitOnce answers from it.
// On a descriptor a failed fsync poisoned, the recovery's own fsync of the
// fresh descriptor is that sync: syncing the same descriptor again would
// prove nothing more. Must be called with l.mu held.
func (l *ChainFileLogger) syncActive() error {
	if l.poisoned {
		return l.recoverPoisoned()
	}
	if err := l.ensureOpen(); err != nil {
		return err
	}
	return l.syncTracked()
}
