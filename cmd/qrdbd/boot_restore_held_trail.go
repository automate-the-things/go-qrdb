package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// heldTrailCapacity bounds the records a standalone boot restore holds
// before its compliance trail opens. The boot window records the sealed
// window's holder operations and the restore's own events: a handful. A
// boot that records more than this refuses the next record rather than
// dropping an earlier one.
const heldTrailCapacity = 4096

// errHeldTrailFull is the cause of a held record refused at capacity.
var errHeldTrailFull = errors.New("the boot restore's held records are at capacity")

// bootRestoreTrailOpened, when set, is called once a standalone boot
// restore's compliance trail has opened, after every part imported. Tests
// set it to prove that order; production never does.
var bootRestoreTrailOpened func()

// heldTrail is the compliance trail of a standalone boot restore until the
// restore has imported every part (#1777). The trail file holds the
// backup's records from the audit phase on, but the live trail opens on it
// only once the system and tenant parts are in too: the boot's own records
// (the sealed window's holder operations, the restore's events) are held
// here in order and appended after the backup's when the trail opens. A
// boot restore that fails never opens the trail, so its cleanup takes back
// only what the audit phase imported and nothing this boot recorded is
// left in a trail it did not complete.
type heldTrail struct {
	open func(context.Context) (audit.AuditLogger, error)

	mu     sync.Mutex
	held   []audit.AuditEvent
	live   audit.AuditLogger
	closed bool
}

// newHeldTrail returns a trail that holds every record until openLive
// opens the real trail with open.
func newHeldTrail(open func(context.Context) (audit.AuditLogger, error)) *heldTrail {
	return &heldTrail{open: open}
}

// openLive opens the real trail, appends the held records to it in the
// order they were emitted, and forwards every later record to it. A
// record the trail refuses fails the open: the trail is closed and the
// boot stops, as it does when the trail cannot be opened at all.
func (t *heldTrail) openLive(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.live != nil {
		return nil
	}
	if t.closed {
		return &audit.WriteError{Backend: "boot-restore-held", Err: errors.New("the trail is closed")}
	}
	live, err := t.open(ctx)
	if err != nil {
		return err
	}
	for _, ev := range t.held {
		if err := live.Emit(ctx, ev); err != nil {
			_ = live.Close()
			return err
		}
	}
	t.held, t.live = nil, live
	return nil
}

// holdLocked holds ev for the trail's open, refusing it at capacity or
// once the trail is closed. Called with t.mu held.
func (t *heldTrail) holdLocked(ev audit.AuditEvent) error {
	if t.closed {
		return &audit.WriteError{Backend: "boot-restore-held", Err: errors.New("the trail is closed")}
	}
	if len(t.held) >= heldTrailCapacity {
		return &audit.WriteError{Backend: "boot-restore-held", Err: errHeldTrailFull}
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	t.held = append(t.held, ev)
	return nil
}

// Emit holds ev until the trail opens, or appends it to the open trail.
func (t *heldTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	t.mu.Lock()
	live := t.live
	if live == nil {
		defer t.mu.Unlock()
		return t.holdLocked(ev)
	}
	t.mu.Unlock()
	return live.Emit(ctx, ev)
}

// EmitOnce holds ev unless a held record is the same keyed event, or, once
// the trail is open, appends it there idempotently.
func (t *heldTrail) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	t.mu.Lock()
	live := t.live
	if live == nil {
		defer t.mu.Unlock()
		for _, have := range t.held {
			if sameHeldEvent(have, ev, attr) {
				return false, nil
			}
		}
		if err := t.holdLocked(ev); err != nil {
			return false, err
		}
		return true, nil
	}
	t.mu.Unlock()
	if once, ok := live.(audit.OnceEmitter); ok {
		return once.EmitOnce(ctx, ev, attr)
	}
	if err := live.Emit(ctx, ev); err != nil {
		return false, err
	}
	return true, nil
}

// sameHeldEvent reports whether have records the same keyed event as want:
// the same tenant, resource and action, and a non-empty Attributes[attr]
// both carry.
func sameHeldEvent(have, want audit.AuditEvent, attr string) bool {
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

// Query reads the open trail. Before it opens nothing serves a query: no
// listener is open during a boot restore.
func (t *heldTrail) Query(ctx context.Context, f audit.Filter) (*audit.Page, error) {
	t.mu.Lock()
	live := t.live
	t.mu.Unlock()
	if live == nil {
		return &audit.Page{}, nil
	}
	return live.Query(ctx, f)
}

// DestinationID names the trail the held records go to.
func (t *heldTrail) DestinationID() string {
	t.mu.Lock()
	live := t.live
	t.mu.Unlock()
	if live == nil {
		return "boot-restore-held"
	}
	return audit.DestinationID(live)
}

// Close closes the open trail; records still held are dropped with the
// boot restore that never completed.
func (t *heldTrail) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed, t.held = true, nil
	if t.live == nil {
		return nil
	}
	return t.live.Close()
}
