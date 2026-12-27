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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// heldTrailCapacity bounds the records a standalone boot restore holds
// before its compliance trail opens. The boot window records the sealed
// window's holder operations and the restore's own events: a handful. A
// boot that records more than this refuses the next record rather than
// dropping an earlier one, and does not start.
const heldTrailCapacity = 4096

// heldTrailID names the held trail itself, in its errors and as a
// destination. Per-destination delivery state is never keyed by it: the node
// delivers to the destinations of the trail it opens (sink).
const heldTrailID = "boot-restore-trail"

var (
	// errHeldTrailFull is the cause of a held record refused at capacity.
	errHeldTrailFull = errors.New("the boot restore's held records are at capacity")
	// errHeldTrailClosed is the cause of a record refused after Close, or
	// after the open failed.
	errHeldTrailClosed = errors.New("the trail is closed")
	// errHeldTrailNotOpen is the cause of a read before the trail opens.
	errHeldTrailNotOpen = errors.New("the trail is not open until the boot restore is complete")
	// errHeldTrailDropped is the cause Close reports for records that never
	// reached the trail.
	errHeldTrailDropped = errors.New("held records dropped with the boot restore that did not complete")
)

// heldRecord is one record held for the trail's open. A non-empty onceAttr
// marks one EmitOnce took, which is appended idempotently.
type heldRecord struct {
	event    audit.AuditEvent
	onceAttr string
}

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
	held   []heldRecord
	live   audit.AuditLogger
	closed bool
	// refused counts the records refused at capacity. The emitter may go on
	// without its record, so the open fails on them.
	refused int
	// dropped counts the held records a failed open did not append, until
	// Close reports them.
	dropped int
}

// The node keeps the held trail as its audit sink for the life of the
// process, so it answers for everything the trail it opens does.
var (
	_ audit.OnceEmitter           = (*heldTrail)(nil)
	_ audit.Verifier              = (*heldTrail)(nil)
	_ audit.IdentifiedDestination = (*heldTrail)(nil)
)

// newHeldTrail returns a trail that holds every record until openLive
// opens the real trail with open.
func newHeldTrail(open func(context.Context) (audit.AuditLogger, error)) *heldTrail {
	return &heldTrail{open: open}
}

// openLive opens the real trail, appends the held records to it in the
// order they were emitted, and forwards every later record to it. A trail
// that cannot be opened, or that refuses a record, fails the boot: the
// opened trail is closed, and every later record is refused. So does a
// record refused at capacity, whatever its emitter made of the refusal: the
// trail would lack it.
func (t *heldTrail) openLive(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return &audit.WriteError{Backend: heldTrailID, Err: errHeldTrailClosed}
	}
	if t.live != nil {
		return nil
	}
	if t.refused > 0 {
		return t.failOpen(0, fmt.Errorf("%w: %d refused", errHeldTrailFull, t.refused))
	}
	live, err := t.open(ctx)
	if err != nil {
		return t.failOpen(0, fmt.Errorf("open the trail: %w", err))
	}
	for i, rec := range t.held {
		if rec.onceAttr != "" {
			_, err = emitOnce(ctx, live, rec.event, rec.onceAttr)
		} else {
			err = live.Emit(ctx, rec.event)
		}
		if err != nil {
			err = fmt.Errorf("held record %d of %d: %w", i+1, len(t.held), err)
			return t.failOpen(i, errors.Join(err, live.Close()))
		}
	}
	t.held, t.live = nil, live
	return nil
}

// failOpen refuses every later record after an open that failed with err,
// and keeps the count of the held records it did not append for Close. The
// caller holds t.mu.
func (t *heldTrail) failOpen(appended int, err error) error {
	t.dropped = len(t.held) - appended
	t.closed, t.held = true, nil
	return &audit.WriteError{Backend: heldTrailID, Err: err}
}

// sink returns the trail the node records on: the one openLive opened, so
// that its destinations are named as on a boot without a restore, or t while
// that is not open.
func (t *heldTrail) sink() audit.AuditLogger {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.live == nil {
		return t
	}
	return t.live
}

// opened returns the open trail, or nil while records are held. A closed
// trail is an error.
func (t *heldTrail) opened() (audit.AuditLogger, error) {
	if t.closed {
		return nil, errHeldTrailClosed
	}
	return t.live, nil
}

// emitHeld holds ev when the trail is not open yet and returns the open
// trail otherwise. It decides both under one lock, so no record is held
// behind an open that has already appended the held ones. held is false for
// a keyed event a held record already is.
func (t *heldTrail) emitHeld(ev audit.AuditEvent, onceAttr string) (live audit.AuditLogger, held bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	live, err = t.opened()
	if err != nil {
		return nil, false, &audit.WriteError{Backend: heldTrailID, Err: err}
	}
	if live != nil {
		return live, false, nil
	}
	if onceAttr != "" {
		for _, have := range t.held {
			if sameHeldEvent(have.event, ev, onceAttr) {
				return nil, false, nil
			}
		}
	}
	if len(t.held) >= heldTrailCapacity {
		t.refused++
		return nil, false, &audit.WriteError{Backend: heldTrailID, Err: errHeldTrailFull}
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	// The caller may reuse its attributes, and what they refer to, once Emit
	// returns.
	if ev.Attributes, err = ownedAttributes(ev.Attributes); err != nil {
		return nil, false, &audit.WriteError{Backend: heldTrailID, Err: err}
	}
	t.held = append(t.held, heldRecord{event: ev, onceAttr: onceAttr})
	return nil, true, nil
}

// ownedAttributes returns attrs in the form the trail file records them,
// which shares no value with attrs. A number keeps its digits. Attributes the
// file could not record are an error now, not when the trail opens.
func ownedAttributes(attrs map[string]any) (map[string]any, error) {
	if attrs == nil {
		return nil, nil
	}
	raw, err := json.Marshal(attrs)
	if err != nil {
		return nil, fmt.Errorf("encode the attributes: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var owned map[string]any
	if err := dec.Decode(&owned); err != nil {
		return nil, fmt.Errorf("decode the attributes: %w", err)
	}
	return owned, nil
}

// Emit holds ev until the trail opens, or appends it to the open trail.
func (t *heldTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	live, _, err := t.emitHeld(ev, "")
	if err != nil || live == nil {
		return err
	}
	return live.Emit(ctx, ev)
}

// EmitOnce holds ev unless a held record is the same keyed event, or, once
// the trail is open, appends it there idempotently.
func (t *heldTrail) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	live, held, err := t.emitHeld(ev, attr)
	if err != nil || live == nil {
		return held, err
	}
	return emitOnce(ctx, live, ev, attr)
}

// emitOnce appends ev once to every trail live writes to. The node's trail
// is an aggregate, which cannot append idempotently itself, so each of its
// destinations is asked. One that cannot (the operational log) took ev when
// the first of the others did, so it takes ev only when none of them held it
// already: the ring of a new process is empty while the trail file holds what
// was restored. Every destination is tried; the errors are joined.
func emitOnce(ctx context.Context, live audit.AuditLogger, ev audit.AuditEvent, attr string) (bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	var (
		plain    []audit.AuditLogger
		errs     []error
		keyed    bool
		present  bool
		appended bool
	)
	for _, trail := range audit.Destinations(live) {
		once, ok := trail.(audit.OnceEmitter)
		if !ok {
			plain = append(plain, trail)
			continue
		}
		keyed = true
		added, err := once.EmitOnce(ctx, ev, attr)
		errs = append(errs, err)
		appended = appended || added
		present = present || (err == nil && !added)
	}
	if keyed && !appended {
		return false, errors.Join(errs...)
	}
	if !present {
		for _, trail := range plain {
			errs = append(errs, trail.Emit(ctx, ev))
		}
	}
	if err := errors.Join(errs...); err != nil {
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

// reader returns the open trail for a read, or *audit.FileError while it is
// not open: the held records are not the trail, so an empty answer would be
// a wrong one.
func (t *heldTrail) reader() (audit.AuditLogger, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	live, err := t.opened()
	if err == nil && live == nil {
		err = errHeldTrailNotOpen
	}
	if err != nil {
		return nil, &audit.FileError{Path: heldTrailID, Err: err}
	}
	return live, nil
}

// Query reads the open trail.
func (t *heldTrail) Query(ctx context.Context, f audit.Filter) (*audit.Page, error) {
	live, err := t.reader()
	if err != nil {
		return nil, err
	}
	return live.Query(ctx, f)
}

// VerifyChainSet verifies the open trail's hash chain.
func (t *heldTrail) VerifyChainSet(ctx context.Context) (*audit.ChainVerification, error) {
	live, err := t.reader()
	if err != nil {
		return nil, err
	}
	v, ok := live.(audit.Verifier)
	if !ok {
		return nil, &audit.VerificationUnsupportedError{}
	}
	return v.VerifyChainSet(ctx)
}

// DestinationID names the trail.
func (t *heldTrail) DestinationID() string { return heldTrailID }

// Close closes the open trail. Records still held, or that a failed open did
// not append, belong to a boot restore that never completed: they are
// dropped, and Close reports how many, once.
func (t *heldTrail) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	live, dropped := t.live, len(t.held)+t.dropped
	t.closed, t.held, t.live, t.dropped = true, nil, nil, 0
	if live != nil {
		return live.Close()
	}
	if dropped > 0 {
		return &audit.WriteError{Backend: heldTrailID, Err: fmt.Errorf("%w: %d", errHeldTrailDropped, dropped)}
	}
	return nil
}
