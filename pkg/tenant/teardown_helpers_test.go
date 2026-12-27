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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

type helperUndoStore struct {
	data map[string][]byte
	err  error
}

func (s *helperUndoStore) Get(_ context.Context, key string) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	v, ok := s.data[key]
	if !ok {
		return nil, seal.ErrSecretNotFound
	}
	return v, nil
}
func (s *helperUndoStore) Put(context.Context, string, []byte) error      { return nil }
func (s *helperUndoStore) Delete(context.Context, string) error           { return nil }
func (s *helperUndoStore) List(context.Context, string) ([]string, error) { return nil, nil }

// TestTeardownErrors_NameTenantAndCause covers the teardown error messages.
func TestTeardownErrors_NameTenantAndCause(t *testing.T) {
	cause := errors.New("boom")
	for _, err := range []error{
		&IdentityReleaseError{TenantID: "acme", Err: cause},
		&TenantDeletedAuditError{TenantID: "acme", Err: cause},
		&CredentialRevocationError{TenantID: "acme", Err: cause},
	} {
		if msg := err.Error(); !strings.Contains(msg, "acme") || !strings.Contains(msg, "boom") {
			t.Fatalf("%T message %q lacks tenant or cause", err, msg)
		}
	}
	pending := &TenantDeletedAuditPendingError{TenantID: "acme", Trails: []string{"a", "b"}}
	if msg := pending.Error(); !strings.Contains(msg, "acme") || !strings.Contains(msg, "a, b") {
		t.Fatalf("pending message %q lacks tenant or trails", msg)
	}
}

// TestReadDeletion_OnlyAnUnauditedRetiredDeletion covers readDeletion's cases.
func TestReadDeletion_OnlyAnUnauditedRetiredDeletion(t *testing.T) {
	ctx := context.Background()
	put := func(ts Tombstone) []byte {
		b, err := json.Marshal(ts)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	key := tombstoneKey("acme")

	if _, _, err := readDeletion(ctx, &helperUndoStore{err: errors.New("io")}, "acme"); err == nil {
		t.Fatal("store fault not reported")
	}
	for name, data := range map[string]map[string][]byte{
		"absent":      {},
		"garbage":     {key: []byte("{")},
		"no deletion": {key: put(Tombstone{ID: "acme"})},
		"audited":     {key: put(Tombstone{ID: "acme", Deletion: &DeletionRecord{ID: "d1", Audited: true}})},
	} {
		ts, _, err := readDeletion(ctx, &helperUndoStore{data: data}, "acme")
		if err != nil || ts != nil {
			t.Fatalf("%s: got %v, %v; want nil, nil", name, ts, err)
		}
	}
	ts, raw, err := readDeletion(ctx, &helperUndoStore{data: map[string][]byte{
		key: put(Tombstone{ID: "acme", Deletion: &DeletionRecord{ID: "d1"}}),
	}}, "acme")
	if err != nil || ts == nil || ts.Deletion.ID != "d1" || len(raw) == 0 {
		t.Fatalf("pending deletion: got %v, %v", ts, err)
	}
}

type pagedTrail struct {
	audit.AuditLogger
	pages []*audit.Page
	err   error
	calls int
}

func (p *pagedTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	if p.err != nil {
		return nil, p.err
	}
	if p.calls >= len(p.pages) {
		return nil, nil
	}
	p.calls++
	return p.pages[p.calls-1], nil
}

// TestHolds_PagesUntilTheDeletionID covers holds' paging and faults.
func TestHolds_PagesUntilTheDeletionID(t *testing.T) {
	ctx := context.Background()
	d := TenantDeletion{TenantID: "acme", DeletionID: "d1"}
	ev := func(id string) audit.AuditEvent {
		return audit.AuditEvent{Attributes: map[string]any{"deletion_id": id}}
	}
	if ok, err := holds(ctx, &pagedTrail{}, TenantDeletion{TenantID: "acme"}); ok || err != nil {
		t.Fatalf("empty id: %v, %v", ok, err)
	}
	if _, err := holds(ctx, &pagedTrail{err: errors.New("q")}, d); err == nil {
		t.Fatal("query fault not reported")
	}
	if ok, err := holds(ctx, &pagedTrail{}, d); ok || err != nil {
		t.Fatalf("nil page: %v, %v", ok, err)
	}
	two := &pagedTrail{pages: []*audit.Page{
		{Events: []audit.AuditEvent{ev("other")}, Next: "c1"},
		{Events: []audit.AuditEvent{ev("d1")}},
	}}
	if ok, err := holds(ctx, two, d); !ok || err != nil {
		t.Fatalf("second page: %v, %v", ok, err)
	}
	none := &pagedTrail{pages: []*audit.Page{{Events: []audit.AuditEvent{ev("other")}}}}
	if ok, err := holds(ctx, none, d); ok || err != nil {
		t.Fatalf("not held: %v, %v", ok, err)
	}
}
