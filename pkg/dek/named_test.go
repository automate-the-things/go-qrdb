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
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
)

// recordingKeyWrapProvider wraps by XOR with a fixed byte, so a wrapped key
// differs from its raw key, and records every raw key it is handed at Wrap,
// without the algorithm header in front of it.
type recordingKeyWrapProvider struct {
	mu  sync.Mutex
	raw [][]byte
}

var _ keywrap.Provider = (*recordingKeyWrapProvider)(nil)

func (p *recordingKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (p *recordingKeyWrapProvider) Wrap(_ context.Context, _ string, key []byte) ([]byte, error) {
	p.mu.Lock()
	p.raw = append(p.raw, append([]byte(nil), key[len(key)-KeySize:]...))
	p.mu.Unlock()
	return xorKey(key), nil
}

func (p *recordingKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return xorKey(wrapped), nil
}

func (p *recordingKeyWrapProvider) rawKeys() [][]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][]byte(nil), p.raw...)
}

func xorKey(in []byte) []byte {
	out := make([]byte, len(in))
	for i, b := range in {
		out[i] = b ^ 0xa5
	}
	return out
}

// newNamedTestKeyring is a Keyring whose key-wrap provider records raw keys.
func newNamedTestKeyring(t *testing.T) (*Keyring, *tenantStores, *recordingKeyWrapProvider) {
	t.Helper()
	p := &recordingKeyWrapProvider{}
	r := keywrap.NewRegistry()
	if err := r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return p, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	stores := newTenantStores()
	k, err := NewKeyring(stores, WithKeyWrapRegistry(r))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k, stores, p
}

func mustCreateKey(t *testing.T, k *Keyring, tenantID, keyName string) *Status {
	t.Helper()
	st, err := k.CreateKey(context.Background(), tenantID, keyName)
	if err != nil {
		t.Fatalf("CreateKey(%s, %s): %v", tenantID, keyName, err)
	}
	return st
}

func mustEncryptKey(t *testing.T, k *Keyring, tenantID, keyName string, pt, aad []byte) *Sealed {
	t.Helper()
	s, err := k.EncryptKey(context.Background(), tenantID, keyName, pt, aad)
	if err != nil {
		t.Fatalf("EncryptKey(%s, %s): %v", tenantID, keyName, err)
	}
	return s
}

// rawRecord returns the stored bytes of a record; nil when absent.
func rawRecord(t *testing.T, stores *tenantStores, tenantID, keyName string) []byte {
	t.Helper()
	store, err := stores.Resolve(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	raw, err := store.Get(context.Background(), recordKey(keyName))
	if err != nil {
		return nil
	}
	return raw
}

func storedRecord(t *testing.T, stores *tenantStores, tenantID, keyName string) *keyringRecord {
	t.Helper()
	raw := rawRecord(t, stores, tenantID, keyName)
	if raw == nil {
		t.Fatalf("no record for %s/%s", tenantID, keyName)
	}
	var rec keyringRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("unmarshal record: %v", err)
	}
	return &rec
}

type namedKeyID struct{ tenant, name string }

// assertSeparateKeys proves a and b are separate keys three ways: a
// ciphertext under one fails authentication under the other, the stored
// records hold different wrapped keys, and rotating, disabling and
// destroying a leaves b's status and decryption intact.
func assertSeparateKeys(t *testing.T, k *Keyring, stores *tenantStores, a, b namedKeyID) {
	t.Helper()
	ctx := context.Background()
	aad := []byte("aad")
	mustCreateKey(t, k, a.tenant, a.name)
	mustCreateKey(t, k, b.tenant, b.name)
	sa := mustEncryptKey(t, k, a.tenant, a.name, []byte("under a"), aad)
	sb := mustEncryptKey(t, k, b.tenant, b.name, []byte("under b"), aad)

	var authErr *AuthenticationFailedError
	if _, err := k.DecryptKey(ctx, b.tenant, b.name, sa.Ciphertext, aad); !errors.As(err, &authErr) {
		t.Fatalf("a's ciphertext under b: err = %v, want *AuthenticationFailedError", err)
	}
	if _, err := k.DecryptKey(ctx, a.tenant, a.name, sb.Ciphertext, aad); !errors.As(err, &authErr) {
		t.Fatalf("b's ciphertext under a: err = %v, want *AuthenticationFailedError", err)
	}

	ra, rb := storedRecord(t, stores, a.tenant, a.name), storedRecord(t, stores, b.tenant, b.name)
	if len(ra.Versions[0].WrappedKey) == 0 || bytes.Equal(ra.Versions[0].WrappedKey, rb.Versions[0].WrappedKey) {
		t.Fatal("the two records hold the same wrapped key")
	}

	before, err := k.KeyStatus(ctx, b.tenant, b.name)
	if err != nil {
		t.Fatalf("KeyStatus(b): %v", err)
	}
	ops := map[string]func(context.Context, string, string) (*Status, error){
		"rotate": k.RotateKey, "disable": k.DisableKey, "destroy": k.DestroyKey,
	}
	for _, op := range []string{"rotate", "disable", "destroy"} {
		if _, err := ops[op](ctx, a.tenant, a.name); err != nil {
			t.Fatalf("%s a: %v", op, err)
		}
		after, err := k.KeyStatus(ctx, b.tenant, b.name)
		if err != nil {
			t.Fatalf("KeyStatus(b) after %s a: %v", op, err)
		}
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("b's status changed after %s a:\nbefore %+v\nafter  %+v", op, before, after)
		}
		opened, err := k.DecryptKey(ctx, b.tenant, b.name, sb.Ciphertext, aad)
		if err != nil || string(opened.Plaintext) != "under b" {
			t.Fatalf("b's decrypt after %s a: %v", op, err)
		}
	}
}

func TestNamedKeys_TwoNamesInOneTenantAreSeparateKeys(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	assertSeparateKeys(t, k, stores, namedKeyID{"acme", "orders"}, namedKeyID{"acme", "invoices"})
}

func TestNamedKeys_OneNameInTwoTenantsAreSeparateKeys(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	assertSeparateKeys(t, k, stores, namedKeyID{"acme", "orders"}, namedKeyID{"globex", "orders"})
}

func TestCreateKeyRefusesATakenName(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	first := mustCreateKey(t, k, "acme", "orders")
	if first.KeyName != "orders" || first.Current != 1 {
		t.Fatalf("CreateKey status = %+v, want name orders at version 1", first)
	}
	raw := rawRecord(t, stores, "acme", "orders")
	_, err := k.CreateKey(context.Background(), "acme", "orders")
	var exists *KeyExistsError
	if !errors.Is(err, ErrKeyExists) || !errors.As(err, &exists) || exists.KeyName != "orders" || exists.TenantID != "acme" {
		t.Fatalf("second CreateKey err = %v, want *KeyExistsError naming acme/orders", err)
	}
	if !bytes.Equal(raw, rawRecord(t, stores, "acme", "orders")) {
		t.Fatal("refused CreateKey changed the stored record")
	}
}

func TestCreateKeyRefusesAnInvalidName(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	bad := map[string]string{
		"empty":         "",
		"129 bytes":     strings.Repeat("a", 129),
		"slash":         "a/b",
		"dot dot":       "..",
		"leading dot":   ".hidden",
		"NUL":           "a\x00b",
		"non-ASCII":     "na\u00efve",
		"leading dash":  "-x",
		"inner space":   "a b",
		"leading under": "_x",
	}
	for label, name := range bad {
		if _, err := k.CreateKey(ctx, "acme", name); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("%s: CreateKey(%q) err = %v, want ErrInvalidInput", label, name, err)
		}
		if _, err := k.KeyStatus(ctx, "acme", name); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("%s: KeyStatus(%q) err = %v, want ErrInvalidInput", label, name, err)
		}
	}
	store, _ := stores.Resolve(ctx, "acme")
	keys, err := store.List(ctx, "__sys:dek")
	if err != nil || len(keys) != 0 {
		t.Fatalf("refused names stored records: %v (err %v)", keys, err)
	}
	for _, name := range []string{"a", "0", strings.Repeat("z", 128), "orders.v2_key-1"} {
		if _, err := k.CreateKey(ctx, "acme", name); err != nil {
			t.Errorf("CreateKey(%q): %v, want accepted", name, err)
		}
	}
}

func TestKeyStatusOfAnUnknownNameIsUnknownKey(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustEncrypt(t, k, "acme", []byte("default"), nil)
	mustCreateKey(t, k, "globex", "orders")
	var unknown *UnknownKeyError
	for name, call := range map[string]func() error{
		"KeyStatus":  func() error { _, err := k.KeyStatus(ctx, "acme", "orders"); return err },
		"RotateKey":  func() error { _, err := k.RotateKey(ctx, "acme", "orders"); return err },
		"DisableKey": func() error { _, err := k.DisableKey(ctx, "acme", "orders"); return err },
		"DestroyKey": func() error { _, err := k.DestroyKey(ctx, "acme", "orders"); return err },
		"EncryptKey": func() error { _, err := k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil); return err },
	} {
		err := call()
		if !errors.Is(err, ErrUnknownKey) || !errors.As(err, &unknown) || unknown.TenantID != "acme" || unknown.KeyName != "orders" {
			t.Errorf("%s err = %v, want *UnknownKeyError naming acme/orders", name, err)
		}
	}
}

func TestListKeysReturnsEveryNameAndNoDefaultKeyring(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	empty, err := k.ListKeys(ctx, "acme")
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("ListKeys of no keys = %v, %v; want an empty, non-nil list", empty, err)
	}
	mustEncrypt(t, k, "acme", []byte("default"), nil)
	for _, name := range []string{"zeta", "alpha", "mid"} {
		mustCreateKey(t, k, "acme", name)
	}
	mustCreateKey(t, k, "globex", "other")
	if _, err := k.DestroyKey(ctx, "acme", "mid"); err != nil {
		t.Fatalf("DestroyKey: %v", err)
	}
	keys, err := k.ListKeys(ctx, "acme")
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	var names []string
	for _, ki := range keys {
		names = append(names, ki.Name)
		if ki.TenantID != "acme" || ki.Current != 1 || ki.Algorithm != Algorithm || ki.CreatedAt.IsZero() {
			t.Errorf("KeyInfo %+v", ki)
		}
	}
	if want := []string{"alpha", "mid", "zeta"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("ListKeys names = %v, want %v", names, want)
	}
	if keys[1].DestroyedAt == nil || keys[1].ProviderID != "" || keys[0].ProviderID == "" {
		t.Fatalf("destroyed key info = %+v, live = %+v", keys[1], keys[0])
	}
}

func TestRotateKeyKeepsOldDataDecryptable(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	old := mustEncryptKey(t, k, "acme", "orders", []byte("v1 data"), []byte("aad"))
	st, err := k.RotateKey(ctx, "acme", "orders")
	if err != nil || st.Current != 2 || len(st.Versions) != 2 {
		t.Fatalf("RotateKey = %+v, %v; want version 2 of 2", st, err)
	}
	fresh := mustEncryptKey(t, k, "acme", "orders", []byte("v2 data"), []byte("aad"))
	if fresh.Version != 2 {
		t.Fatalf("encrypt after rotate used version %d, want 2", fresh.Version)
	}
	opened, err := k.DecryptKey(ctx, "acme", "orders", old.Ciphertext, []byte("aad"))
	if err != nil || opened.Version != 1 || string(opened.Plaintext) != "v1 data" {
		t.Fatalf("old ciphertext after rotate = %+v, %v", opened, err)
	}
}

func TestDisabledKeyRefusesEncryptDecryptAndRotate(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	sealed := mustEncryptKey(t, k, "acme", "orders", []byte("data"), nil)
	st, err := k.DisableKey(ctx, "acme", "orders")
	if err != nil || st.DisabledAt == nil {
		t.Fatalf("DisableKey = %+v, %v", st, err)
	}
	var disabled *KeyDisabledError
	for name, call := range map[string]func() error{
		"EncryptKey": func() error { _, err := k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil); return err },
		"DecryptKey": func() error { _, err := k.DecryptKey(ctx, "acme", "orders", sealed.Ciphertext, nil); return err },
		"RotateKey":  func() error { _, err := k.RotateKey(ctx, "acme", "orders"); return err },
	} {
		err := call()
		if !errors.Is(err, ErrKeyDisabled) || !errors.As(err, &disabled) || !disabled.DisabledAt.Equal(*st.DisabledAt) {
			t.Errorf("%s err = %v, want *KeyDisabledError at %v", name, err, st.DisabledAt)
		}
	}
	if got, err := k.KeyStatus(ctx, "acme", "orders"); err != nil || got.DisabledAt == nil {
		t.Fatalf("KeyStatus of a disabled key = %+v, %v", got, err)
	}
	if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DestroyKey of a disabled key: %v", err)
	}
	if _, err := k.DisableKey(ctx, "acme", "orders"); !errors.Is(err, ErrKeyDestroyed) {
		t.Fatalf("DisableKey of a destroyed key err = %v, want ErrKeyDestroyed", err)
	}
}

func TestDisableKeyTwiceKeepsTheFirstTimestamp(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	clock := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	k.now = func() time.Time { return clock }
	mustCreateKey(t, k, "acme", "orders")
	first, err := k.DisableKey(ctx, "acme", "orders")
	if err != nil || first.DisabledAt == nil || !first.DisabledAt.Equal(clock) {
		t.Fatalf("first DisableKey = %+v, %v", first, err)
	}
	raw := rawRecord(t, stores, "acme", "orders")
	clock = clock.Add(time.Hour)
	second, err := k.DisableKey(ctx, "acme", "orders")
	if err != nil || second.DisabledAt == nil || !second.DisabledAt.Equal(*first.DisabledAt) {
		t.Fatalf("second DisableKey = %+v, %v; want first timestamp %v", second, err, first.DisabledAt)
	}
	if !bytes.Equal(raw, rawRecord(t, stores, "acme", "orders")) {
		t.Fatal("second DisableKey rewrote the record")
	}
}

func TestDestroyedKeyMaterialIsGoneFromTheStore(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	if _, err := k.RotateKey(ctx, "acme", "orders"); err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	sealed := mustEncryptKey(t, k, "acme", "orders", []byte("data"), nil)
	var wrapped [][]byte
	for _, v := range storedRecord(t, stores, "acme", "orders").Versions {
		wrapped = append(wrapped, v.WrappedKey)
	}
	st, err := k.DestroyKey(ctx, "acme", "orders")
	if err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", st, err)
	}
	for _, v := range st.Versions {
		if v.ProviderID != "" || v.KeyRef != "" {
			t.Fatalf("destroyed status still names a wrapping key: %+v", v)
		}
	}
	store, _ := stores.Resolve(ctx, "acme")
	err = store.Scan(ctx, "", func(key string, value []byte) error {
		for _, w := range wrapped {
			if bytes.Contains(value, w) || bytes.Contains(value, []byte(base64.StdEncoding.EncodeToString(w))) {
				t.Errorf("store key %q still holds a destroyed wrapped key", key)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for _, v := range storedRecord(t, stores, "acme", "orders").Versions {
		if v.WrappedKey != nil || v.ProviderID != "" || v.KeyRef != "" {
			t.Fatalf("tombstone version still holds key material: %+v", v)
		}
	}
	if _, err := k.DecryptKey(ctx, "acme", "orders", sealed.Ciphertext, nil); !errors.Is(err, ErrKeyDestroyed) {
		t.Fatalf("DecryptKey after destroy err = %v, want ErrKeyDestroyed", err)
	}
	again, err := k.DestroyKey(ctx, "acme", "orders")
	if err != nil || !again.DestroyedAt.Equal(*st.DestroyedAt) {
		t.Fatalf("second DestroyKey = %+v, %v; want the first timestamp", again, err)
	}
}

func TestDestroyedNameStaysTaken(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DestroyKey: %v", err)
	}
	if _, err := k.CreateKey(ctx, "acme", "orders"); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("CreateKey of a destroyed name err = %v, want ErrKeyExists", err)
	}
	st, err := k.KeyStatus(ctx, "acme", "orders")
	if err != nil || st.DestroyedAt == nil {
		t.Fatalf("KeyStatus of a destroyed key = %+v, %v", st, err)
	}
	for name, call := range map[string]func() error{
		"EncryptKey": func() error { _, err := k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil); return err },
		"RotateKey":  func() error { _, err := k.RotateKey(ctx, "acme", "orders"); return err },
	} {
		if err := call(); !errors.Is(err, ErrKeyDestroyed) {
			t.Errorf("%s err = %v, want ErrKeyDestroyed", name, err)
		}
	}
}

func TestNamedKeyStatusAndListNeverCarryKeyMaterial(t *testing.T) {
	k, stores, rec := newNamedTestKeyring(t)
	ctx := context.Background()
	var results []any
	keep := func(v any, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("call: %v", err)
		}
		results = append(results, v)
	}
	keep(k.CreateKey(ctx, "acme", "orders"))
	keep(k.CreateKey(ctx, "acme", "spare"))
	keep(k.KeyStatus(ctx, "acme", "orders"))
	keep(k.RotateKey(ctx, "acme", "orders"))
	sealed, err := k.EncryptKey(ctx, "acme", "orders", []byte("data"), nil)
	keep(sealed, err)
	keep(k.DecryptKey(ctx, "acme", "orders", sealed.Ciphertext, nil))
	keep(k.ListKeys(ctx, "acme"))

	var secrets [][]byte
	secrets = append(secrets, rec.rawKeys()...)
	for _, name := range []string{"orders", "spare"} {
		for _, v := range storedRecord(t, stores, "acme", name).Versions {
			secrets = append(secrets, v.WrappedKey)
		}
	}
	if len(secrets) != 6 {
		t.Fatalf("captured %d keys, want 3 raw and 3 wrapped", len(secrets))
	}
	keep(k.DisableKey(ctx, "acme", "orders"))
	keep(k.DestroyKey(ctx, "acme", "orders"))
	keep(k.ListKeys(ctx, "acme"))

	for i, v := range results {
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal result %d: %v", i, err)
		}
		for _, s := range secrets {
			if bytes.Contains(out, []byte(base64.StdEncoding.EncodeToString(s))) || bytes.Contains(out, s) {
				t.Fatalf("result %d (%T) carries key material: %s", i, v, out)
			}
		}
	}
}

func TestNamedCiphertextIsRefusedByTheDefaultKeyringAndTheReverse(t *testing.T) {
	k, _, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	def := mustEncrypt(t, k, "acme", []byte("default"), nil)
	mustCreateKey(t, k, "acme", "orders")
	named := mustEncryptKey(t, k, "acme", "orders", []byte("named"), nil)
	if named.Ciphertext[4] != namedCiphertextFormat || def.Ciphertext[4] != ciphertextFormat {
		t.Fatalf("format bytes = %d named, %d default", named.Ciphertext[4], def.Ciphertext[4])
	}
	if _, err := k.Decrypt(ctx, "acme", named.Ciphertext, nil); !errors.Is(err, ErrMalformedCiphertext) {
		t.Fatalf("default Decrypt of a named ciphertext err = %v, want ErrMalformedCiphertext", err)
	}
	if _, err := k.DecryptKey(ctx, "acme", "orders", def.Ciphertext, nil); !errors.Is(err, ErrMalformedCiphertext) {
		t.Fatalf("DecryptKey of a default ciphertext err = %v, want ErrMalformedCiphertext", err)
	}
	// With the format byte forced to match, the name in the AAD still refuses it.
	forged := append([]byte(nil), named.Ciphertext...)
	forged[4] = ciphertextFormat
	if _, err := k.Decrypt(ctx, "acme", forged, nil); !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("default Decrypt of a reformatted named ciphertext err = %v, want ErrAuthenticationFailed", err)
	}
}

func TestNamedRecordUnderAnotherNameIsCorrupt(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	mustCreateKey(t, k, "acme", "orders")
	raw := rawRecord(t, stores, "acme", "orders")
	store, _ := stores.Resolve(ctx, "acme")
	if err := store.Put(ctx, recordKey("invoices"), raw); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := k.KeyStatus(ctx, "acme", "invoices"); !errors.Is(err, ErrCorruptKeyring) {
		t.Fatalf("KeyStatus of a moved record err = %v, want ErrCorruptKeyring", err)
	}
	if _, err := k.EncryptKey(ctx, "acme", "invoices", []byte("x"), nil); !errors.Is(err, ErrCorruptKeyring) {
		t.Fatalf("EncryptKey under a moved record err = %v, want ErrCorruptKeyring", err)
	}
	if _, err := k.ListKeys(ctx, "acme"); !errors.Is(err, ErrCorruptKeyring) {
		t.Fatalf("ListKeys with a moved record err = %v, want ErrCorruptKeyring", err)
	}
	// A named record in the default keyring's place is corrupt too.
	if err := store.Put(ctx, keyringStoreKey, raw); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := k.Status(ctx, "acme"); !errors.Is(err, ErrCorruptKeyring) {
		t.Fatalf("Status with a named record as the default keyring err = %v, want ErrCorruptKeyring", err)
	}
}

func TestConcurrentCreatesOfOneNameOneWins(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	const callers = 16
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		wins    int
		winners []*Status
		others  []error
	)
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st, err := k.CreateKey(context.Background(), "acme", "orders")
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
				winners = append(winners, st)
				return
			}
			others = append(others, err)
		}()
	}
	close(start)
	wg.Wait()
	if wins != 1 {
		t.Fatalf("%d creates won, want exactly 1", wins)
	}
	for _, err := range others {
		if !errors.Is(err, ErrKeyExists) {
			t.Fatalf("losing create err = %v, want ErrKeyExists", err)
		}
	}
	rec := storedRecord(t, stores, "acme", "orders")
	if len(rec.Versions) != 1 || !rec.Versions[0].CreatedAt.Equal(winners[0].Versions[0].CreatedAt) {
		t.Fatalf("stored record %+v is not the winner's", rec)
	}
	sealed := mustEncryptKey(t, k, "acme", "orders", []byte("data"), nil)
	if _, err := k.DecryptKey(context.Background(), "acme", "orders", sealed.Ciphertext, nil); err != nil {
		t.Fatalf("DecryptKey after racing creates: %v", err)
	}
}

func TestDefaultKeyringRecordIsUnchangedByNamedKeys(t *testing.T) {
	k, stores, _ := newNamedTestKeyring(t)
	ctx := context.Background()
	def := mustEncrypt(t, k, "acme", []byte("default"), nil)
	raw := rawRecord(t, stores, "acme", "")
	if bytes.Contains(raw, []byte(`"name"`)) || bytes.Contains(raw, []byte("disabled_at")) || bytes.Contains(raw, []byte("destroyed_at")) {
		t.Fatalf("default record carries named-key fields: %s", raw)
	}
	before, err := k.Status(ctx, "acme")
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	mustCreateKey(t, k, "acme", "orders")
	mustEncryptKey(t, k, "acme", "orders", []byte("named"), nil)
	for _, op := range []func(context.Context, string, string) (*Status, error){k.RotateKey, k.DisableKey, k.DestroyKey} {
		if _, err := op(ctx, "acme", "orders"); err != nil {
			t.Fatalf("named op: %v", err)
		}
	}
	if !bytes.Equal(raw, rawRecord(t, stores, "acme", "")) {
		t.Fatal("named-key operations rewrote the default keyring record")
	}
	after, err := k.Status(ctx, "acme")
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("default Status changed: before %+v after %+v (%v)", before, after, err)
	}
	opened, err := k.Decrypt(ctx, "acme", def.Ciphertext, nil)
	if err != nil || string(opened.Plaintext) != "default" {
		t.Fatalf("default Decrypt after named ops = %v", err)
	}
}
