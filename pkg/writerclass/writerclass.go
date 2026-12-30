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

// Package writerclass is the writer-class record every stored object
// carries, and the one-manager check a store runs before it writes.
//
// An object has one manager: the class (and, for class controller, the
// owner) that created it. A create, a change of declared state, a delete or
// a prune from any other writer is refused with a *RefusedError, which
// matches ErrRefused under errors.Is.
//
// The class is set by the code path that writes (WithWriter), never read
// from a request.
package writerclass

import (
	"context"
	"fmt"
)

// Class names the kind of writer that manages a stored object.
type Class string

const (
	// ClassSeed is the writer that seeds objects at first boot.
	ClassSeed Class = "seed"
	// ClassAPI is the writer an infrastructure-as-code client drives
	// through the API verbs.
	ClassAPI Class = "api"
	// ClassDescriptor is the writer that applies and prunes native
	// descriptors.
	ClassDescriptor Class = "descriptor"
	// ClassController is a reconciler writing objects for an owner.
	ClassController Class = "controller"
)

// valid reports whether c is one of the four writer classes.
func (c Class) valid() bool {
	switch c {
	case ClassSeed, ClassAPI, ClassDescriptor, ClassController:
		return true
	}
	return false
}

// OwnerReference names the object that owns an object a controller
// created: deleting the owner deletes what it owns.
type OwnerReference struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Record is the writer-class record stored with an object: its class and,
// for class controller, its owner.
type Record struct {
	Class Class          `json:"class"`
	Owner OwnerReference `json:"owner,omitzero"`
}

// text renders the record as class, or class(kind/name) with an owner.
func (r Record) text() string {
	if r.Owner == (OwnerReference{}) {
		return string(r.Class)
	}
	return fmt.Sprintf("%s(%s/%s)", r.Class, r.Owner.Kind, r.Owner.Name)
}

// Validate reports whether the record is well formed: a known class; an
// owner with a kind and a name for class controller; no owner for any
// other class.
func (r Record) Validate() error {
	if r.Class == "" {
		return fmt.Errorf("writer class: no class")
	}
	if !r.Class.valid() {
		return fmt.Errorf("writer class: unknown class %q", r.Class)
	}
	if r.Class == ClassController {
		if r.Owner.Kind == "" || r.Owner.Name == "" {
			return fmt.Errorf("writer class: class %s needs an owner kind and name", r.Class)
		}
		return nil
	}
	if r.Owner != (OwnerReference{}) {
		return fmt.Errorf("writer class: class %s takes no owner", r.Class)
	}
	return nil
}

// Op is a class write: a create, a change of declared state, a delete or
// a prune. Status the platform sets on an object is not one.
type Op string

const (
	// OpCreate creates an object.
	OpCreate Op = "create"
	// OpUpdate changes an object's declared state.
	OpUpdate Op = "update"
	// OpDelete deletes an object.
	OpDelete Op = "delete"
	// OpPrune removes an object its manager no longer declares.
	OpPrune Op = "prune"
)

// valid reports whether op is one of the four class writes.
func (op Op) valid() bool {
	switch op {
	case OpCreate, OpUpdate, OpDelete, OpPrune:
		return true
	}
	return false
}

// Check is the one-manager check. held is the record stored with the
// object (zero when op is OpCreate and no object exists), writer the
// record of the code path writing, op the write.
//
// It refuses, with a *RefusedError, a writer with no class or an invalid
// record, an unknown op, an update, delete or prune of an object whose
// held record is missing or invalid, and any write to an existing object
// from a manager other than the one held. The caller sets the error's Kind
// and Name to the object it was writing.
func Check(held, writer Record, op Op) error {
	refused := &RefusedError{Op: op, Held: held, Writer: writer}
	if !op.valid() || writer.Validate() != nil {
		return refused
	}
	if held == (Record{}) {
		if op == OpCreate {
			return nil
		}
		return refused
	}
	if held.Validate() != nil || held != writer {
		return refused
	}
	return nil
}

type writerKey struct{}

// WithWriter returns ctx carrying the writer record of the code path that
// writes. Stores read it with WriterFrom.
func WithWriter(ctx context.Context, r Record) context.Context {
	return context.WithValue(ctx, writerKey{}, r)
}

// WriterFrom returns the writer record WithWriter set on ctx, and whether
// one was set.
func WriterFrom(ctx context.Context) (Record, bool) {
	if ctx == nil {
		return Record{}, false
	}
	r, ok := ctx.Value(writerKey{}).(Record)
	return r, ok
}
