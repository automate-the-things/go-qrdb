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
// the active file -- already holds the same keyed event. The scan and the
// append run under the writer's lock, so no other Emit or EmitOnce of this
// logger can interleave between them. A match in the active file is reported
// only once the file is synced (with syncPerWrite): a line an earlier append
// wrote but whose fsync failed is readable without being durable, and after
// such a failure the sync is the recovery's fsync of a fresh descriptor (see
// recoverPoisoned). A match in an archive needs no sync, because rotate syncs
// the file before renaming it.
func (l *ChainFileLogger) EmitOnce(_ context.Context, ev AuditEvent, attr string) (bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	paths, _, err := rotationSetFiles(l.dir, l.path)
	if err != nil {
		return false, &WriteError{Backend: l.path, Err: err}
	}
	f := Filter{TenantID: ev.TenantID, Resource: ev.Resource, Action: ev.Action}
	for _, p := range paths {
		have, err := scanFile(l.dir, p, f)
		if err != nil {
			return false, &WriteError{Backend: l.path, Err: err}
		}
		for _, h := range have {
			if !sameKeyedEvent(h, ev, attr) {
				continue
			}
			if p == l.path && l.syncPerWrite {
				if err := l.syncActive(); err != nil {
					return false, &WriteError{Backend: l.path, Err: err}
				}
			}
			return false, nil
		}
	}
	if err := l.emitLocked(ev); err != nil {
		return false, err
	}
	return true, nil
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
