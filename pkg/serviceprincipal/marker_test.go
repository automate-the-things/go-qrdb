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

package serviceprincipal

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

func mustDelete(t *testing.T, s Store, tenantID, id string) {
	t.Helper()
	if _, err := s.Delete(in(tenantID), id); err != nil {
		t.Fatalf("Delete(%s): %v", id, err)
	}
}

// repeat makes s generate ids in turn, the last one for ever.
func repeat(s Store, ids ...string) {
	s.(*kvStore).newID = func() string {
		id := ids[0]
		if len(ids) > 1 {
			ids = ids[1:]
		}
		return id
	}
}

func TestDeletedIdentifierStillResolvesInItsTenant(t *testing.T) {
	kv, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "billing")
	before := time.Now().UTC()
	mustDelete(t, s, "acme", p.ID)

	got, err := s.Get(ctx, p.ID)
	if err != nil {
		t.Fatalf("Get of a deleted identifier: %v", err)
	}
	if !got.Deleted() || got.Active() || got.ID != p.ID || got.TenantID != "acme" || got.Kind != KindService ||
		got.Name != "billing" || got.UpdatedAt.Before(before) || !got.CreatedAt.IsZero() {
		t.Fatalf("Get of a deleted identifier = %+v", got)
	}
	if p.Deleted() || (*ServicePrincipal)(nil).Deleted() {
		t.Fatal("a live or absent principal is reported deleted")
	}
	_, err = s.Get(in("other"), p.ID)
	wantAs[*NotFoundError](t, "Get from another tenant", err)
	var deleted *DeletedError
	if errors.As(err, &deleted) {
		t.Fatalf("another tenant is told of the delete: %v", err)
	}
	if l, err := s.List(ctx, &ListRequest{}); err != nil || l.Total != 0 {
		t.Fatalf("List after delete = %+v, %v, want none", l, err)
	}
	for what, call := range map[string]func() error{
		"Disable":   func() error { _, err := s.Disable(ctx, p.ID); return err },
		"Delete":    func() error { _, err := s.Delete(ctx, p.ID); return err },
		"GetByName": func() error { _, err := s.GetByName(ctx, "billing"); return err },
	} {
		err := call()
		wantAs[*NotFoundError](t, what, err)
		if !errors.As(err, &deleted) || deleted.ID != p.ID || deleted.Name != "billing" {
			t.Fatalf("%s of a deleted one = %v, want DeletedError with its id and name", what, err)
		}
	}
	// The marker keeps the identifier, tenant, name and time, nothing else.
	raw, err := kv.Get(ctx, markerKey("acme", p.ID))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != 4 ||
		fields["id"] != p.ID || fields["tenantId"] != "acme" || fields["name"] != "billing" || fields["deletedAt"] == nil {
		t.Fatalf("marker = %s, %v", raw, err)
	}
}

func TestDeletedIdentifierIsNeverGivenOutAgain(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	repeat(s, "one", "one", "two")
	mustCreate(t, s, ctx, "a")
	mustDelete(t, s, "acme", "acme.one")
	if next := mustCreate(t, s, ctx, "a"); next.ID != "acme.two" {
		t.Fatalf("create with a repeated identifier = %q, want the next one", next.ID)
	}
	// One held by a live record is passed over too.
	repeat(s, "two", "three")
	if next := mustCreate(t, s, ctx, "b"); next.ID != "acme.three" {
		t.Fatalf("create with a held identifier = %q, want the next one", next.ID)
	}
	// A generator that only repeats is refused and claims no name.
	repeat(s, "one")
	_, err := s.Create(ctx, &CreateRequest{Name: "c"})
	wantAs[*ConflictError](t, "Create with only used identifiers", err)
	_, err = s.GetByName(ctx, "c")
	wantAs[*NotFoundError](t, "GetByName of a refused create", err)
	if got, err := s.Get(ctx, "acme.one"); err != nil || got.Name != "a" || !got.Deleted() {
		t.Fatalf("the marker after the creates = %+v, %v", got, err)
	}
	// Another tenant never gets it either, whatever its generator repeats and
	// however its own identifier reads.
	for _, tenantID := range []string{"other", "acme.one", "acm"} {
		repeat(s, "one")
		next := mustCreate(t, s, in(tenantID), "a")
		if next.ID == "acme.one" || next.ID == "acme.two" {
			t.Fatalf("tenant %s was given %q, an identifier of acme", tenantID, next.ID)
		}
	}
}

// inner is an authorizer that answers err to every call.
type inner struct{ err error }

func (a inner) Authorize(context.Context, *auth.Identity, string, string) error { return a.err }

// applies reports whether a policy of the given effect that names entry
// applies to the service billing of acme. The inner authorizer answers the
// opposite of the policy.
func applies(t *testing.T, s Store, effect abac.Effect, entry string) bool {
	t.Helper()
	refused := errors.New("inner refused")
	a := inner{}
	if effect == abac.EffectAllow {
		a.err = refused
	}
	authz, err := abac.Decorate(a, abac.WithServiceResolver(NewSubjectResolver(s)), abac.WithPolicies([]*abac.Policy{{
		APIVersion: "abac.quicbaas.io/v1",
		Kind:       "Policy",
		Metadata:   abac.PolicyMetadata{Name: "svc", Tenant: "acme"},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Services: []string{entry}},
			Rules:    []abac.Rule{{Name: "r", Effect: effect, Actions: []string{"read"}, Resources: []string{"kv"}}},
		},
	}}))
	if err != nil {
		t.Fatal(err)
	}
	got := authz.Authorize(in("acme"), auth.NewServicePrincipal("billing", "acme", nil), "kv", "read")
	var denied *abac.PolicyDeniedError
	if got != nil && !errors.Is(got, refused) && !errors.As(got, &denied) {
		t.Fatalf("Authorize = %v", got)
	}
	return (effect == abac.EffectAllow) == (got == nil)
}

func TestNewPrincipalOfADeletedNameMatchesNoOldPolicy(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	old := mustCreate(t, s, ctx, "billing")
	check := func(when string, effect abac.Effect, id string, want bool) {
		t.Helper()
		if got := applies(t, s, effect, id); got != want {
			t.Fatalf("%s: %s that names %s applies = %v, want %v", when, effect, id, got, want)
		}
	}
	check("before the delete", abac.EffectAllow, "id:"+old.ID, true)
	check("before the delete", abac.EffectDeny, "id:"+old.ID, true)
	mustDelete(t, s, "acme", old.ID)
	check("deleted", abac.EffectAllow, "id:"+old.ID, false)
	check("deleted", abac.EffectAllow, "billing", false)
	check("deleted", abac.EffectDeny, "id:"+old.ID, true)
	next := mustCreate(t, s, ctx, "billing")
	check("after a new create", abac.EffectAllow, "id:"+old.ID, false)
	check("after a new create", abac.EffectDeny, "id:"+old.ID, false)
	check("after a new create", abac.EffectAllow, "id:"+next.ID, true)
	check("after a new create", abac.EffectAllow, next.ID, false)
}

// TestInterruptedDeleteLeavesRecordOrMarker fails a delete before and after its
// write is applied.
func TestInterruptedDeleteLeavesRecordOrMarker(t *testing.T) {
	for _, applied := range []bool{false, true} {
		kv, s := newFault(t)
		ctx := in("acme")
		p := mustCreate(t, s, ctx, "a")
		if applied {
			kv.after = func() error { return errDown }
		} else {
			kv.batch = func([]kvstore.KV) (bool, error) { return true, errDown }
		}
		_, err := s.Delete(ctx, p.ID)
		if applied && err != nil {
			t.Fatalf("Delete that was applied = %v, want it to stand", err)
		}
		if !applied {
			wantAs[*StoreError](t, "interrupted Delete", err)
		}
		kv.after, kv.batch = nil, nil
		got, err := s.Get(ctx, p.ID)
		if err != nil || got.Deleted() != applied || got.Name != "a" {
			t.Fatalf("applied=%v: Get after an interrupted delete = %+v, %v", applied, got, err)
		}
		record, err := kv.Get(ctx, primaryKey("acme", p.ID))
		if err != nil {
			t.Fatal(err)
		}
		mark, err := kv.Get(ctx, markerKey("acme", p.ID))
		if err != nil || (record == nil) == (mark == nil) {
			t.Fatalf("applied=%v: record %q, marker %q, %v; want exactly one", applied, record, mark, err)
		}
		// Whoever retries ends with the marker and a free name.
		if _, err := s.Delete(ctx, p.ID); (err != nil) != applied {
			t.Fatalf("applied=%v: retried Delete = %v", applied, err)
		}
		mustCreate(t, s, ctx, "a")
	}
}

// TestDeleteLeavesANameThatIsNotItsOwn deletes a record whose name an earlier
// interrupted delete released and another principal took.
func TestDeleteLeavesANameThatIsNotItsOwn(t *testing.T) {
	kv, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	if err := kv.Delete(ctx, nameKey("acme", "a")); err != nil {
		t.Fatal(err)
	}
	next := mustCreate(t, s, ctx, "a")
	mustDelete(t, s, "acme", p.ID)
	if got, err := s.GetByName(ctx, "a"); err != nil || got.ID != next.ID {
		t.Fatalf("GetByName = %+v, %v, want %s", got, err, next.ID)
	}
}

func TestMarkerGate(t *testing.T) {
	inactive := errors.New("not active")
	var gate error = inactive
	kv := kvstoretest.NewGuardedMemoryStore()
	s, err := NewStore(kv, WithMarkerGate(func() error { return gate }))
	if err != nil {
		t.Fatal(err)
	}
	p := mustCreate(t, s, in("acme"), "a")
	if _, err := s.Delete(in("acme"), p.ID); !errors.Is(err, inactive) {
		t.Fatalf("Delete before activation = %v", err)
	}
	if got, err := s.GetByName(in("acme"), "a"); err != nil || !got.Active() {
		t.Fatalf("after a refused delete = %+v, %v, want it untouched", got, err)
	}
	if _, err := NewSubjectResolver(s).ResolveService(in("acme"), "acme", "a"); !errors.Is(err, inactive) {
		t.Fatalf("ResolveService before activation = %v, want the gate's error", err)
	}
	gate = nil
	mustDelete(t, s, "acme", p.ID)
}

func TestMarkerThatDoesNotMatchItsKeyIsRefused(t *testing.T) {
	ctx := in("acme")
	for what, value := range map[string]string{
		"not JSON":       `{`,
		"another tenant": `{"id":"x","tenantId":"other","name":"a"}`,
		"another id":     `{"id":"y","tenantId":"acme","name":"a"}`,
	} {
		kv, s := newFault(t)
		if err := kv.Put(ctx, markerKey("acme", "x"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		_, err := s.Get(ctx, "x")
		wantAs[*StoreError](t, "Get of "+what, err)
	}
}

func TestReadOfADeletedIdentifierIsAudited(t *testing.T) {
	_, plain := newFault(t)
	log := &recorder{}
	s := WithAudit(plain, log)
	ctx := auth.WithIdentity(in("acme"), &auth.Identity{Subject: "7", TenantID: "acme"})
	p := mustCreate(t, s, ctx, "a")
	mustDelete(t, plain, "acme", p.ID)
	if _, err := s.Get(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	last := log.events[len(log.events)-1]
	if last.Action != AuditActionRead || last.Resource != "service_principal:"+p.ID || last.TenantID != "acme" {
		t.Fatalf("event = %+v, want a read of the deleted identifier", last)
	}
}

// TestConcurrentDeletesAndCreates deletes and creates one name from many
// callers: each identifier is deleted once and none returns.
func TestConcurrentDeletesAndCreates(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	var wg sync.WaitGroup
	var mu sync.Mutex
	deleted := map[string]int{}
	for range 8 {
		wg.Go(func() {
			for range 20 {
				p, err := s.Create(ctx, &CreateRequest{Name: "a"})
				if err != nil {
					if p, err = s.GetByName(ctx, "a"); err != nil {
						continue
					}
				}
				if _, err := s.Delete(ctx, p.ID); err == nil {
					mu.Lock()
					deleted[p.ID]++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	if len(deleted) == 0 {
		t.Fatal("nothing was deleted")
	}
	for id, n := range deleted {
		if got, err := s.Get(ctx, id); n != 1 || err != nil || !got.Deleted() {
			t.Fatalf("%s deleted %d times, Get = %+v, %v", id, n, got, err)
		}
	}
}
