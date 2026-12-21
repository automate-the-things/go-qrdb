// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package dek

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// namedFaultStore is a MemoryKVStore whose Get, PutIfAbsent and Scan fail
// with the error set for them.
type namedFaultStore struct {
	*kvstore.MemoryKVStore
	getErr, putErr, scanErr error
}

func (f *namedFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *namedFaultStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if f.putErr != nil {
		return false, f.putErr
	}
	return f.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (f *namedFaultStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if f.scanErr != nil {
		return f.scanErr
	}
	return f.MemoryKVStore.Scan(ctx, prefix, fn)
}

type namedFaultResolver struct{ store *namedFaultStore }

func (r namedFaultResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

func newNamedFaultKeyring(t *testing.T) (*Keyring, *namedFaultStore) {
	t.Helper()
	r := keywrap.NewRegistry()
	if err := r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &recordingKeyWrapProvider{}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	store := &namedFaultStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	k, err := NewKeyring(namedFaultResolver{store: store}, WithKeyWrapRegistry(r))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k, store
}

// putStoredRecord writes rec, as JSON, at keyName's record key.
func putStoredRecord(t *testing.T, stores *tenantStores, tenantID, keyName string, rec *keyringRecord) {
	t.Helper()
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}
	store, err := stores.Resolve(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := store.Put(context.Background(), recordKey(keyName), raw); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

func TestNamedOperationsRefuseAnEmptyTenantOrInvalidNameBeforeTheStore(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	ct := []byte("QRDB\x02")
	for op, err := range map[string]error{
		"create empty tenant":   second(k.CreateKey(ctx, "", "orders")),
		"status empty tenant":   second(k.KeyStatus(ctx, "", "orders")),
		"list empty tenant":     second(k.ListKeys(ctx, "")),
		"rotate empty tenant":   second(k.RotateKey(ctx, "", "orders")),
		"disable empty tenant":  second(k.DisableKey(ctx, "", "orders")),
		"destroy empty tenant":  second(k.DestroyKey(ctx, "", "orders")),
		"encrypt empty tenant":  second(k.EncryptKey(ctx, "", "orders", []byte("x"), nil)),
		"decrypt empty tenant":  second(k.DecryptKey(ctx, "", "orders", ct, nil)),
		"rotate invalid name":   second(k.RotateKey(ctx, "acme", "a/b")),
		"disable invalid name":  second(k.DisableKey(ctx, "acme", "a/b")),
		"destroy invalid name":  second(k.DestroyKey(ctx, "acme", "a/b")),
		"encrypt invalid name":  second(k.EncryptKey(ctx, "acme", "a/b", []byte("x"), nil)),
		"decrypt invalid name":  second(k.DecryptKey(ctx, "acme", "a/b", ct, nil)),
		"decrypt empty name":    second(k.DecryptKey(ctx, "acme", "", ct, nil)),
		"encrypt dot-dot name":  second(k.EncryptKey(ctx, "acme", "..", []byte("x"), nil)),
		"status 129-byte name":  second(k.KeyStatus(ctx, "acme", string(make([]byte, 129)))),
		"destroy leading dot":   second(k.DestroyKey(ctx, "acme", ".x")),
		"disable leading under": second(k.DisableKey(ctx, "acme", "_x")),
	} {
		if !errors.Is(err, ErrInvalidInput) {
			t.Errorf("%s: err = %v, want ErrInvalidInput", op, err)
		}
	}
	stores.mu.Lock()
	resolved := len(stores.stores)
	stores.mu.Unlock()
	if resolved != 0 {
		t.Fatalf("refused calls resolved %d tenant stores, want none", resolved)
	}
}

func TestUnresolvableTenantRefusesEveryNamedOperation(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	ct := mustEncryptKey(t, k, "acme", "orders", []byte("x"), nil).Ciphertext
	sealed := errors.New("tenant sealed")
	stores.mu.Lock()
	stores.err = sealed
	stores.mu.Unlock()
	for op, err := range map[string]error{
		"create":  second(k.CreateKey(ctx, "acme", "invoices")),
		"status":  second(k.KeyStatus(ctx, "acme", "orders")),
		"list":    second(k.ListKeys(ctx, "acme")),
		"rotate":  second(k.RotateKey(ctx, "acme", "orders")),
		"disable": second(k.DisableKey(ctx, "acme", "orders")),
		"destroy": second(k.DestroyKey(ctx, "acme", "orders")),
		"encrypt": second(k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil)),
		"decrypt": second(k.DecryptKey(ctx, "acme", "orders", ct, nil)),
	} {
		var ue *KeyringUnavailableError
		if !errors.As(err, &ue) || ue.TenantID != "acme" || !errors.Is(err, sealed) {
			t.Errorf("%s: err = %v, want *KeyringUnavailableError for acme wrapping the cause", op, err)
		}
	}
}

func TestNamedStoreFailuresAreStoreErrorsNamingTheStep(t *testing.T) {
	ctx := context.Background()
	assertStoreErr := func(t *testing.T, op string, err error, wantOp string, cause error) {
		t.Helper()
		var se *StoreError
		if !errors.As(err, &se) || se.TenantID != "acme" || se.Op != wantOp || !errors.Is(err, cause) {
			t.Errorf("%s: err = %v, want *StoreError %q for acme wrapping the cause", op, err, wantOp)
		}
	}

	t.Run("read", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		mustCreateKey(t, k, "acme", "orders")
		ct := mustEncryptKey(t, k, "acme", "orders", []byte("x"), nil).Ciphertext
		cause := errors.New("disk read failed")
		store.getErr = cause
		for op, err := range map[string]error{
			"create":  second(k.CreateKey(ctx, "acme", "invoices")),
			"status":  second(k.KeyStatus(ctx, "acme", "orders")),
			"rotate":  second(k.RotateKey(ctx, "acme", "orders")),
			"disable": second(k.DisableKey(ctx, "acme", "orders")),
			"destroy": second(k.DestroyKey(ctx, "acme", "orders")),
			"encrypt": second(k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil)),
			"decrypt": second(k.DecryptKey(ctx, "acme", "orders", ct, nil)),
		} {
			assertStoreErr(t, op, err, "read", cause)
		}
	})

	t.Run("create write", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		cause := errors.New("disk full")
		store.putErr = cause
		_, err := k.CreateKey(ctx, "acme", "orders")
		assertStoreErr(t, "create", err, "write", cause)
		store.putErr = nil
		if _, err := k.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, ErrUnknownKey) {
			t.Fatalf("KeyStatus after a failed create: err = %v, want ErrUnknownKey", err)
		}
	})

	t.Run("list scan", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		mustCreateKey(t, k, "acme", "orders")
		cause := errors.New("iterator failed")
		store.scanErr = cause
		keys, err := k.ListKeys(ctx, "acme")
		assertStoreErr(t, "list", err, "list", cause)
		if keys != nil {
			t.Fatalf("ListKeys on a failed scan returned %v, want nil", keys)
		}
	})
}

func TestCreateKeyUnderAFailingProviderStoresNothing(t *testing.T) {
	ctx := context.Background()
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &refusingUnwrapProvider{}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	stores := newTenantStores()
	k, err := NewKeyring(stores, WithKeyWrapRegistry(registry))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	if _, err := k.CreateKey(ctx, "acme", "orders"); !errors.Is(err, ErrKeyWrapFailed) {
		t.Fatalf("CreateKey under a provider that cannot Wrap: err = %v, want ErrKeyWrapFailed", err)
	}
	if raw := rawRecord(t, stores, "acme", "orders"); raw != nil {
		t.Fatalf("failed CreateKey stored a record: %s", raw)
	}
	if _, err := k.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("KeyStatus after a failed create: err = %v, want ErrUnknownKey", err)
	}
}

func TestListKeysRefusesARecordStoredUnderAnInvalidName(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	rec := storedRecord(t, stores, "acme", "orders")
	rec.Name = "a b"
	putStoredRecord(t, stores, "acme", "a b", rec)
	keys, err := k.ListKeys(ctx, "acme")
	var ce *CorruptKeyringError
	if !errors.As(err, &ce) || ce.TenantID != "acme" || !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ListKeys over an invalid stored name: err = %v, want *CorruptKeyringError wrapping ErrInvalidInput", err)
	}
	if keys != nil {
		t.Fatalf("ListKeys over an invalid stored name returned %v, want nil", keys)
	}
}

func TestMisshapenNamedStateIsACorruptRecord(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	t.Run("default keyring carrying disabled_at", func(t *testing.T) {
		k, stores, _ := newNamedTestKeyring(t)
		mustEncrypt(t, k, "acme", []byte("x"), nil)
		rec := storedRecord(t, stores, "acme", "")
		rec.DisabledAt = &at
		putStoredRecord(t, stores, "acme", "", rec)
		if _, err := k.Status(ctx, "acme"); !errors.Is(err, ErrCorruptKeyring) {
			t.Fatalf("Status: err = %v, want ErrCorruptKeyring", err)
		}
		if _, err := k.Encrypt(ctx, "acme", []byte("x"), nil); !errors.Is(err, ErrCorruptKeyring) {
			t.Fatalf("Encrypt: err = %v, want ErrCorruptKeyring", err)
		}
	})

	t.Run("default keyring carrying destroyed_at", func(t *testing.T) {
		k, stores, _ := newNamedTestKeyring(t)
		mustEncrypt(t, k, "acme", []byte("x"), nil)
		rec := storedRecord(t, stores, "acme", "")
		rec.DestroyedAt = &at
		putStoredRecord(t, stores, "acme", "", rec)
		if _, err := k.Status(ctx, "acme"); !errors.Is(err, ErrCorruptKeyring) {
			t.Fatalf("Status: err = %v, want ErrCorruptKeyring", err)
		}
	})

	t.Run("tombstone with no current version", func(t *testing.T) {
		k, stores, _ := newNamedTestKeyring(t)
		mustCreateKey(t, k, "acme", "orders")
		if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
			t.Fatalf("DestroyKey: %v", err)
		}
		rec := storedRecord(t, stores, "acme", "orders")
		rec.Current = 99
		putStoredRecord(t, stores, "acme", "orders", rec)
		if _, err := k.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, ErrCorruptKeyring) {
			t.Fatalf("KeyStatus: err = %v, want ErrCorruptKeyring", err)
		}
	})

	for field, set := range map[string]func(*versionRecord){
		"wrapped key": func(v *versionRecord) { v.WrappedKey = []byte{1} },
		"provider ID": func(v *versionRecord) { v.ProviderID = keywrap.SoftwareProviderID },
		"key ref":     func(v *versionRecord) { v.KeyRef = "ref" },
	} {
		t.Run("tombstone still holding its "+field, func(t *testing.T) {
			k, stores, _ := newNamedTestKeyring(t)
			mustCreateKey(t, k, "acme", "orders")
			if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
				t.Fatalf("DestroyKey: %v", err)
			}
			rec := storedRecord(t, stores, "acme", "orders")
			set(&rec.Versions[0])
			putStoredRecord(t, stores, "acme", "orders", rec)
			if _, err := k.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, ErrCorruptKeyring) {
				t.Fatalf("KeyStatus: err = %v, want ErrCorruptKeyring", err)
			}
			if _, err := k.CreateKey(ctx, "acme", "orders"); !errors.Is(err, ErrCorruptKeyring) {
				t.Fatalf("CreateKey over the corrupt tombstone: err = %v, want ErrCorruptKeyring", err)
			}
		})
	}
}
