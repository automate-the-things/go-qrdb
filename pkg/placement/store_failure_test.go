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

package placement

import (
	"context"
	"errors"
	"testing"
)

// errKV is a KV whose operations all fail with errBackend, exercising the
// store's error-wrapping paths. It optionally satisfies Watcher with a failing
// Watch when watch is true.
type errKV struct {
	watch bool
}

var errBackend = errors.New("backend boom")

func (e *errKV) Put(context.Context, string, []byte) error   { return errBackend }
func (e *errKV) Get(context.Context, string) ([]byte, error) { return nil, errBackend }
func (e *errKV) Delete(context.Context, string) error        { return errBackend }
func (e *errKV) Scan(context.Context, string, func(string, []byte) error) error {
	return errBackend
}

func (e *errKV) Watch(context.Context, string) (<-chan WatchEvent, error) {
	return nil, errBackend
}

// TestSplitPlacementKey: the key parser accepts well-formed keys and rejects others.
func TestSplitPlacementKey(t *testing.T) {
	cases := []struct {
		name          string
		key           string
		wantT, wantDB string
		wantOK        bool
	}{
		{"valid", PlacementPrefix + "acme/orders", "acme", "orders", true},
		{"wrong prefix", "other/acme/orders", "", "", false},
		{"too short", "x", "", "", false},
		{"no slash", PlacementPrefix + "acmeorders", "", "", false},
		{"empty tenant", PlacementPrefix + "/orders", "", "orders", false},
		{"empty database", PlacementPrefix + "acme/", "acme", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotT, gotDB, ok := splitPlacementKey(tc.key)
			if ok != tc.wantOK || gotT != tc.wantT || gotDB != tc.wantDB {
				t.Fatalf("splitPlacementKey(%q) = (%q,%q,%v), want (%q,%q,%v)",
					tc.key, gotT, gotDB, ok, tc.wantT, tc.wantDB, tc.wantOK)
			}
		})
	}
}

// TestStore_PutNil rejects a nil placement.
func TestStore_PutNil(t *testing.T) {
	s, _ := NewStore(newFakeKV())
	if err := s.Put(context.Background(), nil); !errors.Is(err, ErrPlacementNotFound) {
		t.Fatalf("Put(nil) error = %v, want ErrPlacementNotFound", err)
	}
}

// TestStore_BackendErrors verifies each operation wraps the backend failure in a
// StoreError that still matches the underlying cause.
func TestStore_BackendErrors(t *testing.T) {
	s, _ := NewStore(&errKV{})
	ctx := context.Background()
	p := samplePlacement("acme", "orders", 1)

	if err := s.Put(ctx, p); !errors.Is(err, errBackend) {
		t.Fatalf("Put error = %v, want errBackend", err)
	}
	if _, err := s.Get(ctx, "acme", "orders"); !errors.Is(err, errBackend) {
		t.Fatalf("Get error = %v, want errBackend", err)
	}
	if err := s.Delete(ctx, "acme", "orders"); !errors.Is(err, errBackend) {
		t.Fatalf("Delete error = %v, want errBackend", err)
	}
	if _, err := s.List(ctx); !errors.Is(err, errBackend) {
		t.Fatalf("List error = %v, want errBackend", err)
	}
	if _, err := s.ListForTenant(ctx, "acme"); !errors.Is(err, errBackend) {
		t.Fatalf("ListForTenant error = %v, want errBackend", err)
	}
}

// TestStore_GetDeleteValidation: Get and Delete refuse an empty identity.
func TestStore_GetDeleteValidation(t *testing.T) {
	s, _ := NewStore(newFakeKV())
	ctx := context.Background()
	if _, err := s.Get(ctx, "", "db"); !errors.Is(err, ErrEmptyTenant) {
		t.Errorf("Get empty tenant = %v, want ErrEmptyTenant", err)
	}
	if _, err := s.Get(ctx, "t", ""); !errors.Is(err, ErrEmptyDatabase) {
		t.Errorf("Get empty database = %v, want ErrEmptyDatabase", err)
	}
	if err := s.Delete(ctx, "", "db"); !errors.Is(err, ErrEmptyTenant) {
		t.Errorf("Delete empty tenant = %v, want ErrEmptyTenant", err)
	}
	if err := s.Delete(ctx, "t", ""); !errors.Is(err, ErrEmptyDatabase) {
		t.Errorf("Delete empty database = %v, want ErrEmptyDatabase", err)
	}
	if _, err := s.ListForTenant(ctx, ""); !errors.Is(err, ErrEmptyTenant) {
		t.Errorf("ListForTenant empty tenant = %v, want ErrEmptyTenant", err)
	}
}

// TestStore_DecodeErrors verifies an undecodable stored value fails Get/List
// rather than yielding a partial or corrupt view.
func TestStore_DecodeErrors(t *testing.T) {
	kv := newFakeKV()
	s, _ := NewStore(kv)
	ctx := context.Background()
	_ = kv.Put(ctx, placementKey("acme", "orders"), []byte("{not json"))

	if _, err := s.Get(ctx, "acme", "orders"); err == nil {
		t.Fatalf("Get of corrupt record returned nil error")
	}
	if _, err := s.List(ctx); err == nil {
		t.Fatalf("List over corrupt record returned nil error")
	}
	if _, err := s.ListForTenant(ctx, "acme"); err == nil {
		t.Fatalf("ListForTenant over corrupt record returned nil error")
	}
}

// TestStore_WatchBackendError surfaces a backend Watch failure as a StoreError.
func TestStore_WatchBackendError(t *testing.T) {
	s, _ := NewStore(&errKV{watch: true})
	_, err := s.Watch(context.Background())
	if !errors.Is(err, errBackend) {
		t.Fatalf("Watch error = %v, want errBackend", err)
	}
	var se *StoreError
	if !errors.As(err, &se) || se.Op != "watch" {
		t.Fatalf("Watch error = %v, want StoreError{Op: watch}", err)
	}
}

// TestStore_WatchContextCancel drains a closed feed: cancelling ctx closes the
// translated event channel.
func TestStore_WatchContextCancel(t *testing.T) {
	kv := newWatchKV()
	s, _ := NewStore(kv)
	ctx, cancel := context.WithCancel(context.Background())

	events, err := s.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	cancel()
	// Either ctx.Done fires or the source closes; both close the out channel.
	for range events {
	}
}

// TestStore_WatchClosedFeed closes the underlying feed and confirms the
// translated stream closes too.
func TestStore_WatchClosedFeed(t *testing.T) {
	kv := newWatchKV()
	s, _ := NewStore(kv)
	events, err := s.Watch(context.Background())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	close(kv.ch)
	for range events {
	}
}

// TestTranslateEvent_UndecodableEvents: an event that cannot be decoded is dropped.
func TestTranslateEvent_UndecodableEvents(t *testing.T) {
	cases := []struct {
		name string
		ev   WatchEvent
	}{
		{"put empty value", WatchEvent{Key: placementKey("a", "b")}},
		{"put bad value", WatchEvent{Key: placementKey("a", "b"), Value: []byte("{bad")}},
		{"delete unparseable key", WatchEvent{Deleted: true, Key: "not-a-placement-key"}},
		{"delete bad prev value", WatchEvent{Deleted: true, Key: "bad", PrevValue: []byte("{bad")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := translateEvent(tc.ev); ok {
				t.Fatalf("translateEvent(%+v) ok = true, want false", tc.ev)
			}
		})
	}
}

// TestTranslateEvent_DeleteFromKey recovers identity from the key when no prior
// value is supplied.
func TestTranslateEvent_DeleteFromKey(t *testing.T) {
	ev, ok := translateEvent(WatchEvent{Deleted: true, Key: placementKey("acme", "orders")})
	if !ok || ev.Type != EventDelete || ev.TenantID != "acme" || ev.Database != "orders" {
		t.Fatalf("translateEvent = (%+v,%v), want EventDelete acme/orders", ev, ok)
	}
}
