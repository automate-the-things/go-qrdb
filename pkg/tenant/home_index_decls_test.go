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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// declRecorder counts the registrations a fake home takes, by entity type,
// and refuses the entity types in refuse with their error.
type declRecorder struct {
	calls  map[string]int
	refuse map[string]error
}

func newDeclRecorder() *declRecorder {
	return &declRecorder{calls: map[string]int{}, refuse: map[string]error{}}
}

func (r *declRecorder) register(entityType string) error {
	r.calls[entityType]++
	return r.refuse[entityType]
}

// genHome is a home store whose opener reports its generation.
type genHome struct {
	HomeKVStore
	rec *declRecorder
	gen uint64
}

func (h *genHome) RegisterEntityIndexes(entityType string, _ []kvstore.EntityIndex) error {
	return h.rec.register(entityType)
}

// applyGen applies d to h with h's generation, as admitted does.
func applyGen(d *homeIndexDecls, h *genHome) error { return d.apply(context.Background(), h, h.gen) }

// valueHome is a home store whose dynamic value is not comparable: comparing
// two interfaces holding it panics.
type valueHome struct {
	HomeKVStore
	rec   *declRecorder
	extra []int
}

func (h valueHome) RegisterEntityIndexes(entityType string, _ []kvstore.EntityIndex) error {
	return h.rec.register(entityType)
}

var testDecl = []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name", IndexName: "by-name"}}

// A store whose dynamic value is not comparable is a valid kvstore.KVStore:
// applying the declarations to it must not compare it (finding 10), and,
// since its identity is unknown, every operation takes the declarations
// again, which registration's idempotence allows.
func TestHomeIndexDecls_NonComparableStoreDoesNotPanic(t *testing.T) {
	rec := newDeclRecorder()
	var d homeIndexDecls
	d.declare("groups", testDecl)
	for i := range 3 {
		if err := d.apply(context.Background(), valueHome{rec: rec, extra: []int{i}}, 0); err != nil {
			t.Fatalf("apply %d: %v", i, err)
		}
	}
	if rec.calls["groups"] != 3 {
		t.Fatalf("registrations = %d, want 3 (one per operation)", rec.calls["groups"])
	}
}

// A store whose opener reports its generation is matched on it: the declarations
// keep no reference to its engine (finding 4), a second operation on the
// same open home registers nothing again, and a home opened anew takes the
// declarations again.
func TestHomeIndexDecls_GenerationReportingHomeIsNotRetained(t *testing.T) {
	rec := newDeclRecorder()
	var d homeIndexDecls
	if err := applyGen(&d, &genHome{rec: rec, gen: 1}); err != nil {
		t.Fatalf("apply with no declaration: %v", err)
	}
	if d.gen != 0 {
		t.Fatal("an apply with no declaration queued retained the home")
	}
	d.declare("groups", testDecl)
	first := &genHome{rec: rec, gen: 7}
	for range 2 {
		if err := applyGen(&d, first); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
	if rec.calls["groups"] != 1 {
		t.Fatalf("registrations on one open home = %d, want 1", rec.calls["groups"])
	}
	if err := applyGen(&d, &genHome{rec: rec, gen: 8}); err != nil {
		t.Fatalf("apply on the reopened home: %v", err)
	}
	if rec.calls["groups"] != 2 {
		t.Fatalf("registrations after a reopen = %d, want 2", rec.calls["groups"])
	}
}

// A declaration the home refuses for good (the index cap, a unique index
// over existing duplicates) is reported once and dropped (finding 8): the
// next operation runs without retrying it, and the declarations after it
// still reach the home.
func TestHomeIndexDecls_RefusedDeclarationIsTerminal(t *testing.T) {
	rec := newDeclRecorder()
	capErr := errors.New("index: create exceeds index.max_indexes")
	rec.refuse["groups"] = &HomeIndexRefusedError{EntityType: "groups", Err: capErr}
	var d homeIndexDecls
	d.declare("groups", testDecl)
	d.declare("users", testDecl)
	home := &genHome{rec: rec, gen: 3}

	err := applyGen(&d, home)
	var refused *HomeIndexRefusedError
	if !errors.As(err, &refused) || refused.EntityType != "groups" || !errors.Is(err, capErr) {
		t.Fatalf("first apply = %v, want HomeIndexRefusedError for groups wrapping the cap error", err)
	}
	if rec.calls["users"] != 1 {
		t.Fatalf("users registrations = %d, want 1 (the declarations after a refused one still apply)", rec.calls["users"])
	}
	if err := applyGen(&d, home); err != nil {
		t.Fatalf("second apply = %v, want nil: a refused declaration must not block later operations", err)
	}
	if rec.calls["groups"] != 1 {
		t.Fatalf("groups registrations = %d, want 1 (no retry)", rec.calls["groups"])
	}
}

// An operation that reports only its own refusals leaves the others, whether
// or not a declaration is still queued, for the next that reports all.
func TestHomeIndexDecls_RefusalsAreLeftForTheirDeclarer(t *testing.T) {
	rec := newDeclRecorder()
	capErr := errors.New("index: create exceeds index.max_indexes")
	rec.refuse["groups"] = &HomeIndexRefusedError{EntityType: "groups", Err: capErr}
	rec.refuse["users"] = &HomeIndexRefusedError{EntityType: "users", Err: capErr}
	var d homeIndexDecls
	d.declare("groups", testDecl)
	d.declare("users", []kvstore.EntityIndex{{FieldName: "Name"}})
	home := &genHome{rec: rec, gen: 3}
	reported := func(ctx context.Context) string {
		var refused *HomeIndexRefusedError
		if err := d.apply(ctx, home, home.gen); !errors.As(err, &refused) {
			return ""
		}
		return refused.EntityType
	}
	ctx := context.Background()
	for i, step := range []struct {
		ctx  context.Context
		want string
	}{
		{withOwnIndexRefusals(ctx), ""},
		{withOwnIndexRefusals(ctx, "users.Name"), "users"},
		{withOwnIndexRefusals(ctx, "users.Name"), ""},
		{ctx, "groups"},
		{ctx, ""},
	} {
		if got := reported(step.ctx); got != step.want {
			t.Fatalf("operation %d reported %q, want %q", i, got, step.want)
		}
	}
}

// A transient registration failure is not a refusal: the declaration stays,
// is retried at the next operation, and the definition after it is tracked
// on its own.
func TestHomeIndexDecls_TransientFailureKeepsDeclaration(t *testing.T) {
	rec := newDeclRecorder()
	rec.refuse["groups"] = errors.New("raft: proposal dropped")
	var d homeIndexDecls
	d.declare("groups", append(testDecl, kvstore.EntityIndex{FieldName: "ID", JSONFieldName: "id", IndexName: "by-id"}))
	if len(d.decls) != 2 {
		t.Fatalf("declarations = %d, want one per definition", len(d.decls))
	}
	home := &genHome{rec: rec, gen: 5}
	if err := applyGen(&d, home); err == nil {
		t.Fatal("apply with a transient failure = nil")
	}
	delete(rec.refuse, "groups")
	if err := applyGen(&d, home); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(d.decls) != 2 || d.applied != 2 {
		t.Fatalf("declarations = %d applied = %d, want 2 and 2", len(d.decls), d.applied)
	}
}

// A generation-0 home is never remembered: every apply starts over.
func TestHomeIndexDecls_GenerationZeroRetainsNothing(t *testing.T) {
	rec := newDeclRecorder()
	var d homeIndexDecls
	d.declare("groups", testDecl)
	for range 2 {
		if err := applyGen(&d, &genHome{rec: rec}); err != nil {
			t.Fatal(err)
		}
	}
	if d.gen != 0 || rec.calls["groups"] != 2 {
		t.Fatalf("gen = %d calls = %d, want 0 and 2", d.gen, rec.calls["groups"])
	}
}

// A failure of the home's availability is not a refusal: the declaration
// stays and reaches the home at the next operation.
func TestHomeIndexDecls_UnavailableHomeKeepsDeclaration(t *testing.T) {
	rec := newDeclRecorder()
	rec.refuse["groups"] = seal.ErrSealed
	var d homeIndexDecls
	d.declare("groups", testDecl)
	home := &genHome{rec: rec, gen: 4}
	if err := applyGen(&d, home); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("apply on a sealed home = %v, want seal.ErrSealed", err)
	}
	delete(rec.refuse, "groups")
	if err := applyGen(&d, home); err != nil {
		t.Fatalf("apply after unseal: %v", err)
	}
	if rec.calls["groups"] != 2 || len(d.decls) != 1 {
		t.Fatalf("registrations = %d, declarations = %d; want 2 and 1", rec.calls["groups"], len(d.decls))
	}
}
