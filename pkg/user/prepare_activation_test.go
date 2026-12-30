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

package user

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// copyKeys returns every key and value kv holds.
func copyKeys(t *testing.T, kv kvstore.KVStore) map[string][]byte {
	t.Helper()
	ctx := context.Background()
	keys, err := kv.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		value, err := kv.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		out[key] = bytes.Clone(value)
	}
	return out
}

// sameKeys reports whether two copies hold the same keys and bytes.
func sameKeys(a, b map[string][]byte) bool {
	return maps.EqualFunc(a, b, bytes.Equal)
}

// decodedWithoutUpdate decodes a stored record and drops its update time, the
// one field two builds of the same change may differ in.
func decodedWithoutUpdate(t *testing.T, raw []byte) *User {
	t.Helper()
	u := &User{}
	if err := json.Unmarshal(raw, u); err != nil {
		t.Fatalf("unmarshal record: %v", err)
	}
	u.UpdatedAt = time.Time{}
	return u
}

// activationTrail returns the events after the first n, reduced to what does
// not depend on when they were emitted.
func activationTrail(al *fakeAuditLogger, n int) []audit.AuditEvent {
	events := al.snapshot()[n:]
	for i := range events {
		events[i] = audit.AuditEvent{
			Action:     events[i].Action,
			Actor:      events[i].Actor,
			TenantID:   events[i].TenantID,
			Attributes: events[i].Attributes,
		}
	}
	return events
}

func TestPrepareActivation_MatchesActivatePending(t *testing.T) {
	builds := map[string]func(*testing.T, kvstore.KVStore, *fakeAuditLogger) UserServicer{
		"store": func(t *testing.T, kv kvstore.KVStore, al *fakeAuditLogger) UserServicer {
			svc, err := NewStore(kv, newTestIDGen(t), WithAuditLogger(al))
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			return svc
		},
		"routed": func(t *testing.T, kv kvstore.KVStore, al *fakeAuditLogger) UserServicer {
			svc, err := NewRoutingService(&fakeResolver{shared: kv, tenants: map[string]kvstore.KVStore{}}, newTestIDGen(t), WithAuditLogger(al))
			if err != nil {
				t.Fatalf("NewRoutingService: %v", err)
			}
			return svc
		},
	}
	for name, build := range builds {
		t.Run(name, func(t *testing.T) {
			kv := newMemKVStore()
			al := &fakeAuditLogger{}
			svc := build(t, kv, al)
			ctx := tenant.WithTenantID(auditCtx(), "acme")
			u, err := svc.CreateUser(ctx, &CreateUserRequest{
				Username: "invitee", TenantID: "acme", Name: "Invitee",
				RoleIDs: []string{"viewer"}, WithoutEmailLoginKey: true, Pending: true,
			})
			if err != nil {
				t.Fatalf("CreateUser: %v", err)
			}
			preparer, ok := svc.(PendingActivationPreparer)
			if !ok {
				t.Fatalf("%T is not a PendingActivationPreparer", svc)
			}

			before := copyKeys(t, kv)
			events := len(al.snapshot())
			prepared, err := preparer.PrepareActivation(ctx, u.ID)
			if err != nil {
				t.Fatalf("PrepareActivation: %v", err)
			}
			if !sameKeys(before, copyKeys(t, kv)) {
				t.Fatal("PrepareActivation wrote to the store")
			}
			if got := len(al.snapshot()); got != events {
				t.Fatalf("PrepareActivation emitted %d audit records", got-events)
			}

			key := PrimaryRecordKey(u.ID)
			if prepared.Guard.Key != key || prepared.Write.Key != key {
				t.Fatalf("guard key %q, write key %q, want %q", prepared.Guard.Key, prepared.Write.Key, key)
			}
			if !bytes.Equal(prepared.Guard.Value, before[key]) {
				t.Fatal("Guard.Value is not the stored record")
			}
			decoded := &User{}
			if uerr := json.Unmarshal(prepared.Guard.Value, decoded); uerr != nil {
				t.Fatalf("unmarshal guard: %v", uerr)
			}
			if !reflect.DeepEqual(prepared.Pending, decoded) || prepared.Pending.Lifecycle != LifecyclePending {
				t.Fatalf("Pending = %+v, want the decoding of Guard.Value", prepared.Pending)
			}
			if prepared.User.Lifecycle != LifecycleActive {
				t.Fatalf("User.Lifecycle = %s, want active", prepared.User.Lifecycle)
			}

			// The trail of a commit the caller made, beside the one
			// ActivatePending leaves for the same account.
			preparer.ActivationCommitted(ctx, prepared)
			joined := activationTrail(al, events)
			events = len(al.snapshot())
			if _, aerr := ActivatePendingOn(ctx, svc, u.ID); aerr != nil {
				t.Fatalf("ActivatePending: %v", aerr)
			}
			own := activationTrail(al, events)
			if len(own) != 2 || own[0].Action != "update" || own[1].Action != "activate_pending" {
				t.Fatalf("ActivatePending left %+v, want update and activate_pending", own)
			}
			if !reflect.DeepEqual(joined, own) {
				t.Fatalf("ActivationCommitted left %+v, want %+v", joined, own)
			}

			stored := copyKeys(t, kv)[key]
			if got, want := decodedWithoutUpdate(t, prepared.Write.Value), decodedWithoutUpdate(t, stored); !reflect.DeepEqual(got, want) {
				t.Fatalf("prepared record %+v, ActivatePending committed %+v", got, want)
			}

			var notPending *AccountNotPendingError
			if _, err := preparer.PrepareActivation(ctx, u.ID); !errors.As(err, &notPending) {
				t.Fatalf("active account: err = %v, want *AccountNotPendingError", err)
			}
			var missing *UserNotFoundError
			if _, err := preparer.PrepareActivation(ctx, 424242); !errors.As(err, &missing) {
				t.Fatalf("unknown account: err = %v, want *UserNotFoundError", err)
			}
			var invalid *ValidationError
			if _, err := preparer.PrepareActivation(ctx, 0); !errors.As(err, &invalid) {
				t.Fatalf("zero id: err = %v, want *ValidationError", err)
			}
		})
	}
}

func TestPrepareActivation_StoreFaults(t *testing.T) {
	ctx := context.Background()
	kv := newMemKVStore()
	svc, err := NewStore(kv, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	preparer := svc.(PendingActivationPreparer)
	if err := kv.Put(ctx, PrimaryRecordKey(7), []byte("{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var fault *StoreError
	if _, err := preparer.PrepareActivation(ctx, 7); !errors.As(err, &fault) {
		t.Fatalf("undecodable record: err = %v, want *StoreError", err)
	}

	// A tenant whose store no longer resolves leaves no trail and does not
	// disturb the caller, whose commit stands.
	routed, err := NewRoutingService(&fakeResolver{shared: kv, sealed: map[string]bool{"acme": true}}, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	r := routed.(PendingActivationPreparer)
	ctx = tenant.WithTenantID(ctx, "acme")
	r.ActivationCommitted(ctx, &PendingActivation{Pending: &User{}, User: &User{ID: 7, TenantID: "acme"}})
	if _, err := r.PrepareActivation(ctx, 7); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("sealed tenant: err = %v, want ErrTenantSealed", err)
	}
}
