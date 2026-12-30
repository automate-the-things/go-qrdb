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

package dek

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// namedFaultStore is a MemoryKVStore whose Get, PutIfAbsent, Scan and List
// fail with the error set for them. getErrKey, when set, fails Get of that
// one key alone; phantom, when set, is listed though no record holds it.
type namedFaultStore struct {
	*kvstore.MemoryKVStore
	getErr, putErr, scanErr, listErr error
	getErrKey                        string
	phantom                          string
}

func (f *namedFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil && (f.getErrKey == "" || f.getErrKey == key) {
		return nil, f.getErr
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *namedFaultStore) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	keys, err := f.MemoryKVStore.List(ctx, prefix)
	if f.phantom != "" {
		keys = append(keys, f.phantom)
	}
	return keys, err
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

	t.Run("list", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		mustCreateKey(t, k, "acme", "orders")
		cause := errors.New("iterator failed")
		store.listErr = cause
		keys, err := k.ListKeys(ctx, "acme")
		assertStoreErr(t, "list", err, "list", cause)
		if keys != nil {
			t.Fatalf("ListKeys on a failed listing returned %v, want nil", keys)
		}
	})

	t.Run("list read of one record", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		for _, name := range []string{"a", "b", "c"} {
			mustCreateKey(t, k, "acme", name)
		}
		cause := errors.New("value read failed")
		store.getErr, store.getErrKey = cause, recordKey("b")
		keys, err := k.ListKeys(ctx, "acme")
		assertStoreErr(t, "list", err, "read", cause)
		if keys != nil {
			t.Fatalf("ListKeys with one unreadable record returned %v, want nil, not a subset", keys)
		}
	})

	t.Run("listed name with no record", func(t *testing.T) {
		k, store := newNamedFaultKeyring(t)
		mustCreateKey(t, k, "acme", "orders")
		store.phantom = recordKey("ghost")
		keys, err := k.ListKeys(ctx, "acme")
		var se *StoreError
		if !errors.As(err, &se) || se.TenantID != "acme" || se.Op != "list" || !strings.Contains(err.Error(), `"ghost"`) {
			t.Fatalf("ListKeys over a listed name with no record: err = %v, want *StoreError list naming the key", err)
		}
		if keys != nil {
			t.Fatalf("ListKeys over a listed name with no record returned %v, want nil", keys)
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

// lendingStore models a store whose Scan lends its own cached values, as the
// fast state machine backend's Scan does: the slice a scan hands out is the
// one a later Get copies from, until a write replaces it. With scanLimit > 0
// a scan also stops, without an error, after that many entries, as a capped
// scan does. With lendGets a Get lends the cached value too, as the legacy
// fast state machine lookup does, and failCAS makes that many compare-and-
// swaps report a lost race without writing.
type lendingStore struct {
	*kvstore.MemoryKVStore
	mu        sync.Mutex
	lent      map[string][]byte
	scanLimit int
	lendGets  bool
	failCAS   int
}

func newLendingStore() *lendingStore {
	return &lendingStore{MemoryKVStore: kvstore.NewMemoryKVStore(), lent: map[string][]byte{}}
}

func (l *lendingStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	var keys []string
	var values [][]byte
	if err := l.MemoryKVStore.Scan(ctx, prefix, func(key string, value []byte) error {
		keys, values = append(keys, key), append(values, value)
		return nil
	}); err != nil {
		return err
	}
	for i, key := range keys {
		if l.scanLimit > 0 && i >= l.scanLimit {
			return nil
		}
		l.mu.Lock()
		v, ok := l.lent[key]
		if !ok {
			v = values[i]
			l.lent[key] = v
		}
		l.mu.Unlock()
		if err := fn(key, v); err != nil {
			return err
		}
	}
	return nil
}

func (l *lendingStore) Get(ctx context.Context, key string) ([]byte, error) {
	l.mu.Lock()
	v, ok := l.lent[key]
	lendGets := l.lendGets
	l.mu.Unlock()
	if lendGets {
		if ok {
			return v, nil
		}
		v, err := l.MemoryKVStore.Get(ctx, key)
		if err != nil || v == nil {
			return v, err
		}
		l.mu.Lock()
		l.lent[key] = v
		l.mu.Unlock()
		return v, nil
	}
	if ok {
		return append([]byte(nil), v...), nil
	}
	return l.MemoryKVStore.Get(ctx, key)
}

func (l *lendingStore) forget(key string) {
	l.mu.Lock()
	delete(l.lent, key)
	l.mu.Unlock()
}

func (l *lendingStore) Put(ctx context.Context, key string, value []byte) error {
	l.forget(key)
	return l.MemoryKVStore.Put(ctx, key, value)
}

func (l *lendingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	l.forget(key)
	return l.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (l *lendingStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	l.mu.Lock()
	lose := l.failCAS > 0
	if lose {
		l.failCAS--
	}
	l.mu.Unlock()
	if lose {
		return false, nil
	}
	l.forget(key)
	return l.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
}

type lendingResolver struct{ store *lendingStore }

func (r lendingResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

func newLendingNamedKeyring(t *testing.T, store *lendingStore) *Keyring {
	t.Helper()
	r := keywrap.NewRegistry()
	if err := r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &recordingKeyWrapProvider{}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	k, err := NewKeyring(lendingResolver{store: store}, WithKeyWrapRegistry(r))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k
}

// TestListKeysLeavesAStoresLentValuesIntact lists named keys on a store
// whose scan lends its cached values and proves the records are unchanged
// and every key still works afterwards: listing never wipes a value it does
// not own.
func TestListKeysLeavesAStoresLentValuesIntact(t *testing.T) {
	ctx := context.Background()
	store := newLendingStore()
	k := newLendingNamedKeyring(t, store)
	aad := []byte("aad")
	mustCreateKey(t, k, "acme", "orders")
	mustCreateKey(t, k, "acme", "invoices")
	sealed := mustEncryptKey(t, k, "acme", "orders", []byte("pay me"), aad)

	before := map[string][]byte{}
	if err := store.Scan(ctx, namedKeyPrefix, func(key string, value []byte) error {
		before[key] = append([]byte(nil), value...)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for i := 0; i < 2; i++ {
		keys, err := k.ListKeys(ctx, "acme")
		if err != nil || len(keys) != 2 {
			t.Fatalf("ListKeys #%d = %v, %v; want two keys", i+1, keys, err)
		}
	}
	for key, want := range before {
		got, err := store.Get(ctx, key)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("record %s after ListKeys = %q, %v; want it unchanged", key, got, err)
		}
	}
	if opened, err := k.DecryptKey(ctx, "acme", "orders", sealed.Ciphertext, aad); err != nil || string(opened.Plaintext) != "pay me" {
		t.Fatalf("DecryptKey after ListKeys = %+v, %v", opened, err)
	}
	for _, name := range []string{"orders", "invoices"} {
		if _, err := k.RotateKey(ctx, "acme", name); err != nil {
			t.Fatalf("RotateKey(%s) after ListKeys: %v", name, err)
		}
	}
}

// TestFailedSwapLeavesAStoresLentRecordIntact rotates the default keyring
// and a named key on a store whose Get lends its cached value, with the first
// compare-and-swap of each losing a race: the retry must find the record the
// store holds, not one wiped by the keyring, and the rotation succeeds
// (finding 2, review of #2799).
func TestFailedSwapLeavesAStoresLentRecordIntact(t *testing.T) {
	ctx := context.Background()
	store := newLendingStore()
	k := newLendingNamedKeyring(t, store)
	mustCreateKey(t, k, "acme", "orders")
	defaultBefore, err := k.Rotate(ctx, "acme")
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	store.mu.Lock()
	store.lendGets = true
	store.mu.Unlock()
	want := map[string]uint64{"default keyring": defaultBefore.Current + 1, "named key": 2}
	for label, rotate := range map[string]func() (*Status, error){
		"default keyring": func() (*Status, error) { return k.Rotate(ctx, "acme") },
		"named key":       func() (*Status, error) { return k.RotateKey(ctx, "acme", "orders") },
	} {
		store.mu.Lock()
		store.failCAS = 1
		store.mu.Unlock()
		st, err := rotate()
		if err != nil || st.Current != want[label] {
			t.Fatalf("%s: rotate after a lost swap = %+v, %v; want version %d", label, st, err, want[label])
		}
	}
	if st, err := k.KeyStatus(ctx, "acme", "orders"); err != nil || st.Current != 2 {
		t.Fatalf("KeyStatus = %+v, %v; want version 2", st, err)
	}
	if st, err := k.Status(ctx, "acme"); err != nil || st.Current != want["default keyring"] {
		t.Fatalf("Status = %+v, %v; want version %d", st, err, want["default keyring"])
	}
}

// TestListKeysIsCompleteWhenAScanStopsEarly lists more keys than a capped
// scan returns and proves every one is listed.
func TestListKeysIsCompleteWhenAScanStopsEarly(t *testing.T) {
	ctx := context.Background()
	store := newLendingStore()
	store.scanLimit = 1
	k := newLendingNamedKeyring(t, store)
	want := []string{"a", "b", "c", "d"}
	for _, name := range want {
		mustCreateKey(t, k, "acme", name)
	}
	keys, err := k.ListKeys(ctx, "acme")
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	var got []string
	for _, ki := range keys {
		got = append(got, ki.Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ListKeys names = %v, want %v", got, want)
	}
}

// TestDecryptKeyReportsTheKeysStateBeforeTheCiphertexts checks a disabled,
// destroyed or unknown key refuses any ciphertext, malformed or not, with
// its own state's error.
func TestDecryptKeyReportsTheKeysStateBeforeTheCiphertexts(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "off")
	mustCreateKey(t, k, "acme", "gone")
	good := mustEncryptKey(t, k, "acme", "off", []byte("x"), nil).Ciphertext
	defaultCT := mustEncrypt(t, k, "acme", []byte("x"), nil).Ciphertext
	if _, err := k.DisableKey(ctx, "acme", "off"); err != nil {
		t.Fatalf("DisableKey: %v", err)
	}
	if _, err := k.DestroyKey(ctx, "acme", "gone"); err != nil {
		t.Fatalf("DestroyKey: %v", err)
	}
	ciphertexts := map[string][]byte{
		"nil":                      nil,
		"short":                    []byte("QR"),
		"bad magic":                bytes.Repeat([]byte{0xFF}, 64),
		"default keyring format":   defaultCT,
		"its own ciphertext":       good,
		"truncated own ciphertext": good[:len(good)-1],
	}
	for label, ct := range ciphertexts {
		if _, err := k.DecryptKey(ctx, "acme", "off", ct, nil); !errors.Is(err, ErrKeyDisabled) {
			t.Errorf("disabled key, %s: err = %v, want ErrKeyDisabled", label, err)
		}
		if _, err := k.DecryptKey(ctx, "acme", "gone", ct, nil); !errors.Is(err, ErrKeyDestroyed) {
			t.Errorf("destroyed key, %s: err = %v, want ErrKeyDestroyed", label, err)
		}
		if _, err := k.DecryptKey(ctx, "acme", "never", ct, nil); !errors.Is(err, ErrUnknownKey) {
			t.Errorf("unknown key, %s: err = %v, want ErrUnknownKey", label, err)
		}
	}
}
