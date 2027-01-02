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

package service

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// interruptedStore runs interrupt once, before the next guarded batch: another
// writer that commits between a service's reads and its write.
type interruptedStore struct {
	*kvstoretest.GuardedMemoryStore
	interrupt func()
	batches   int
}

func (s *interruptedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	s.batches++
	if run := s.interrupt; run != nil {
		s.interrupt = nil
		run()
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// swappingFactorKV is a store that guards single keys and no batch.
type swappingFactorKV struct {
	AuthFactorKV
	factorSetStore
}

// putOnlyFactorKV is a store that can guard no write.
type putOnlyFactorKV struct{ AuthFactorKV }

func newUsageService(t *testing.T, kv AuthFactorKV) *userAuthFactorService {
	t.Helper()
	svc, err := newUserAuthFactorService(UserAuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("newUserAuthFactorService: %v", err)
	}
	return svc
}

// enrollCounted records the fido2 factor id of user 7 with the metadata md and
// returns the record as a verifier is handed it.
func enrollCounted(t *testing.T, svc *userAuthFactorService, id string, md map[string]string) *auth.AuthFactor {
	t.Helper()
	factor := fido2Factor(id, 7, []byte("cred-"+id))
	factor.Metadata = md
	if err := svc.AddAttested(context.Background(), 7, factor, auth.VerifiedAttestation{Level: auth.AttestationLevelNone}); err != nil {
		t.Fatalf("AddAttested: %v", err)
	}
	return readFactor(t, svc, id)
}

func readFactor(t *testing.T, svc *userAuthFactorService, id string) *auth.AuthFactor {
	t.Helper()
	factor, err := svc.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get(%q): %v", id, err)
	}
	return factor
}

func requireUsage(t *testing.T, svc *userAuthFactorService, id, count string, usedAt time.Time) {
	t.Helper()
	got := readFactor(t, svc, id)
	if got.Metadata[auth.MetadataPasskeySignCount] != count {
		t.Errorf("sign count = %q, want %q", got.Metadata[auth.MetadataPasskeySignCount], count)
	}
	if got.LastUsedAt == nil || !got.LastUsedAt.Equal(usedAt) {
		t.Errorf("last use = %v, want %v", got.LastUsedAt, usedAt)
	}
}

func TestRecordUsage_ChangedRecordConflicts(t *testing.T) {
	ctx := context.Background()
	usedAt := time.Date(2026, 12, 1, 10, 0, 0, 5, time.UTC)

	for name, change := range map[string]func(svc *userAuthFactorService, seen *auth.AuthFactor) error{
		"another sign-in's counter": func(svc *userAuthFactorService, seen *auth.AuthFactor) error {
			return svc.RecordUsage(ctx, seen, 9, usedAt.Add(-time.Minute))
		},
		"last use alone": func(svc *userAuthFactorService, seen *auth.AuthFactor) error {
			return svc.MarkUsed(ctx, seen.ID, usedAt.Add(-time.Minute))
		},
		"revocation": func(svc *userAuthFactorService, seen *auth.AuthFactor) error {
			return svc.Remove(ctx, seen.ID, true)
		},
	} {
		requireConflict := func(t *testing.T, svc *userAuthFactorService, seen *auth.AuthFactor, before func() *auth.AuthFactor) {
			t.Helper()
			err := svc.RecordUsage(ctx, seen, 8, usedAt)
			var conflict *auth.FactorUsageConflictError
			if !errors.As(err, &conflict) || conflict.FactorID != "f" {
				t.Fatalf("RecordUsage = %v, want FactorUsageConflictError for the factor", err)
			}
			if got := readFactor(t, svc, "f"); !reflect.DeepEqual(got, before()) {
				t.Errorf("a conflict wrote the record: %+v, want %+v", got, before())
			}
		}

		t.Run(name+" before the call", func(t *testing.T) {
			svc := newUsageService(t, kvstoretest.NewGuardedMemoryStore())
			seen := enrollCounted(t, svc, "f", passkeyMetadata())
			if err := change(svc, seen); err != nil {
				t.Fatalf("change: %v", err)
			}
			changed := readFactor(t, svc, "f")
			requireConflict(t, svc, seen, func() *auth.AuthFactor { return changed })
		})

		// The change lands after the service compared the record: the guard is
		// missed and the comparison is made again.
		t.Run(name+" before the write", func(t *testing.T) {
			store := &interruptedStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			svc := newUsageService(t, store)
			other := newUsageService(t, store.GuardedMemoryStore)
			seen := enrollCounted(t, svc, "f", passkeyMetadata())
			var changed *auth.AuthFactor
			store.interrupt = func() {
				if err := change(other, seen); err != nil {
					t.Errorf("change: %v", err)
				}
				changed = readFactor(t, other, "f")
			}
			requireConflict(t, svc, seen, func() *auth.AuthFactor { return changed })
		})
	}

	t.Run("an unchanged record is written once", func(t *testing.T) {
		store := &interruptedStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
		svc := newUsageService(t, store)
		seen := enrollCounted(t, svc, "f", passkeyMetadata())
		store.batches = 0
		if err := svc.RecordUsage(ctx, seen, 8, usedAt); err != nil {
			t.Fatalf("RecordUsage: %v", err)
		}
		if store.batches != 1 {
			t.Errorf("%d batches, want 1", store.batches)
		}
		requireUsage(t, svc, "f", "8", usedAt)
		var conflict *auth.FactorUsageConflictError
		if err := svc.RecordUsage(ctx, seen, 8, usedAt); !errors.As(err, &conflict) {
			t.Errorf("a second write of the same usage = %v, want a conflict", err)
		}
		// What a sign-in writes is what the next one is handed.
		if err := svc.RecordUsage(ctx, readFactor(t, svc, "f"), 9, usedAt.Add(time.Second)); err != nil {
			t.Fatalf("next RecordUsage: %v", err)
		}
		requireUsage(t, svc, "f", "9", usedAt.Add(time.Second))
	})

	t.Run("a record without a counter takes its first", func(t *testing.T) {
		svc := newUsageService(t, kvstoretest.NewGuardedMemoryStore())
		seen := enrollCounted(t, svc, "f", nil)
		if err := svc.RecordUsage(ctx, seen, 0, usedAt); err != nil {
			t.Fatalf("RecordUsage: %v", err)
		}
		requireUsage(t, svc, "f", "0", usedAt)
	})

	t.Run("a changed factor set alone does not conflict", func(t *testing.T) {
		store := &interruptedStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
		svc := newUsageService(t, store)
		other := newUsageService(t, store.GuardedMemoryStore)
		seen := enrollCounted(t, svc, "f", passkeyMetadata())
		store.batches = 0
		store.interrupt = func() { enrollCounted(t, other, "g", passkeyMetadata()) }
		if err := svc.RecordUsage(ctx, seen, 8, usedAt); err != nil {
			t.Fatalf("RecordUsage: %v", err)
		}
		if store.batches != 2 {
			t.Errorf("%d batches, want the missed one and its retry", store.batches)
		}
		requireUsage(t, svc, "f", "8", usedAt)
	})

	t.Run("a store that guards single keys", func(t *testing.T) {
		store := kvstoretest.NewGuardedMemoryStore()
		svc := newUsageService(t, swappingFactorKV{AuthFactorKV: putOnlyFactorKV{store}, factorSetStore: store})
		if svc.batchStore() != nil {
			t.Fatal("the store under test offers guarded batches")
		}
		seen := enrollCounted(t, svc, "f", passkeyMetadata())
		if err := svc.RecordUsage(ctx, seen, 8, usedAt); err != nil {
			t.Fatalf("RecordUsage: %v", err)
		}
		requireUsage(t, svc, "f", "8", usedAt)
		var conflict *auth.FactorUsageConflictError
		if err := svc.RecordUsage(ctx, seen, 9, usedAt); !errors.As(err, &conflict) {
			t.Errorf("RecordUsage on a changed record = %v, want a conflict", err)
		}
	})

	t.Run("refused", func(t *testing.T) {
		store := kvstoretest.NewGuardedMemoryStore()
		svc := newUsageService(t, store)
		seen := enrollCounted(t, svc, "f", passkeyMetadata())
		if err := svc.Add(ctx, 7, mtlsFactor("m", 7, []byte("cred-m"))); err != nil {
			t.Fatalf("Add: %v", err)
		}
		for name, call := range map[string]struct {
			svc  *userAuthFactorService
			seen *auth.AuthFactor
		}{
			"no factor":               {svc, nil},
			"no factor id":            {svc, &auth.AuthFactor{Type: auth.AuthFactorFIDO2}},
			"another factor type":     {svc, readFactor(t, svc, "m")},
			"a store without a guard": {newUsageService(t, putOnlyFactorKV{store}), seen},
		} {
			var invalid *auth.InvalidFactorError
			if err := call.svc.RecordUsage(ctx, call.seen, 8, usedAt); !errors.As(err, &invalid) {
				t.Errorf("%s: RecordUsage = %v, want InvalidFactorError", name, err)
			}
		}
		if got := readFactor(t, svc, "f"); !reflect.DeepEqual(got, seen) {
			t.Errorf("a refused call wrote the record: %+v", got)
		}
		absent := *seen
		absent.ID = "absent"
		var notFound *auth.FactorNotFoundError
		if err := svc.RecordUsage(ctx, &absent, 8, usedAt); !errors.As(err, &notFound) {
			t.Errorf("absent factor: RecordUsage = %v, want FactorNotFoundError", err)
		}
	})
}
