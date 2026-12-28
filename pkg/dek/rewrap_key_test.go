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

package dek

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
)

var errKEKDown = errors.New("wrapping key unavailable")

// recordingKEK is a keywrap.Provider with its own wrapping key: it unwraps
// only what it wrapped, under the key reference it wrapped it with. Every
// wrapping is distinct, and it keeps what it was handed and returned.
type recordingKEK struct {
	id string
	// onWrap, when set, runs inside Wrap before the key is wrapped.
	onWrap func()
	// wrapErr and unwrapErr fail the call; emptyWrap returns no bytes.
	wrapErr, unwrapErr error
	emptyWrap          bool

	mu        sync.Mutex
	seq       byte
	wrapped   map[string][]byte // last wrapping by key reference
	seen      [][]byte          // copies of every raw key
	unwrapped [][]byte          // the very slices Unwrap returned
}

var _ keywrap.Provider = (*recordingKEK)(nil)

func (p *recordingKEK) ProviderID() string { return p.id }

func (p *recordingKEK) Wrap(_ context.Context, keyRef string, key []byte) ([]byte, error) {
	if p.onWrap != nil {
		p.onWrap()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.wrapErr != nil {
		return nil, p.wrapErr
	}
	if p.emptyWrap {
		return nil, nil
	}
	p.seen = append(p.seen, bytes.Clone(key))
	p.seq++
	out := append([]byte(p.id+"|"+keyRef+"|"), p.seq)
	for _, b := range key {
		out = append(out, b^0xa5^p.seq)
	}
	if p.wrapped == nil {
		p.wrapped = map[string][]byte{}
	}
	p.wrapped[keyRef] = bytes.Clone(out)
	return out, nil
}

func (p *recordingKEK) Unwrap(_ context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.unwrapErr != nil {
		return nil, p.unwrapErr
	}
	body, ok := bytes.CutPrefix(wrapped, []byte(p.id+"|"+keyRef+"|"))
	if !ok || len(body) < 1 {
		return nil, &keywrap.UnwrapFailedError{}
	}
	key := make([]byte, 0, len(body)-1)
	for _, b := range body[1:] {
		key = append(key, b^0xa5^body[0])
	}
	p.unwrapped = append(p.unwrapped, key)
	return key, nil
}

func (p *recordingKEK) lastWrapped(keyRef string) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.wrapped[keyRef]
}

// kekKeyring is a keyring over stores that wraps under configured, with the
// other providers registered for unwrapping only.
func kekKeyring(t *testing.T, stores *tenantStores, configured keywrap.Provider, others ...keywrap.Provider) *Keyring {
	t.Helper()
	return kekKeyringRef(t, stores, "", configured, others...)
}

// kekKeyringRef is kekKeyring with every tenant's key reference set to
// keyRef; empty keeps the default.
func kekKeyringRef(t *testing.T, stores *tenantStores, keyRef string, configured keywrap.Provider, others ...keywrap.Provider) *Keyring {
	t.Helper()
	var refFunc func(string) string
	if keyRef != "" {
		refFunc = func(string) string { return keyRef }
	}
	return kekKeyringRefFunc(t, stores, refFunc, configured, others...)
}

// kekKeyringRefFunc is kekKeyringRef with the key-reference function itself:
// nil keeps the default reference, and a function that returns "" is
// configured as given.
func kekKeyringRefFunc(t *testing.T, stores *tenantStores, refFunc func(string) string, configured keywrap.Provider, others ...keywrap.Provider) *Keyring {
	t.Helper()
	r := keywrap.NewRegistry()
	for _, p := range append([]keywrap.Provider{configured}, others...) {
		if err := r.Register(p.ProviderID(), func() (keywrap.Provider, error) { return p, nil }); err != nil {
			t.Fatalf("Register(%s): %v", p.ProviderID(), err)
		}
	}
	opts := []KeyringOption{WithKeyWrapRegistry(r), WithProviderID(configured.ProviderID())}
	if refFunc != nil {
		opts = append(opts, WithKeyRef(refFunc))
	}
	k, err := NewKeyring(stores, opts...)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k
}

func mustEncryptUnder(t *testing.T, k *Keyring, keyName, plaintext string) *Sealed {
	t.Helper()
	if keyName != "" {
		return mustEncryptKey(t, k, "acme", keyName, []byte(plaintext), nil)
	}
	sealed, err := k.Encrypt(context.Background(), "acme", []byte(plaintext), nil)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	return sealed
}

func assertOpens(t *testing.T, k *Keyring, keyName string, sealed *Sealed, want string) {
	t.Helper()
	var opened *Opened
	var err error
	if keyName != "" {
		opened, err = k.DecryptKey(context.Background(), "acme", keyName, sealed.Ciphertext, nil)
	} else {
		opened, err = k.Decrypt(context.Background(), "acme", sealed.Ciphertext, nil)
	}
	if err != nil || string(opened.Plaintext) != want || opened.Version != sealed.Version {
		t.Fatalf("decrypt under %q = %+v, %v; want %q under version %d", keyName, opened, err, want, sealed.Version)
	}
}

func TestRewrapKey_OldCiphertextsStillDecrypt(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	kekOld, kekNew := &recordingKEK{id: "kek-old"}, &recordingKEK{id: "kek-new"}
	sealed := mustEncryptUnder(t, kekKeyring(t, stores, kekOld), "", "before")
	before := storedRecord(t, stores, "acme", "").Versions[0]
	if before.ProviderID != "kek-old" {
		t.Fatalf("minted under %q, want kek-old", before.ProviderID)
	}

	st, err := kekKeyring(t, stores, kekNew, kekOld).RewrapKey(ctx, "acme", "", 1)
	if err != nil {
		t.Fatalf("RewrapKey: %v", err)
	}
	if st.TenantID != "acme" || st.Current != 1 || len(st.Versions) != 1 || st.Versions[0].ProviderID != "kek-new" {
		t.Fatalf("status = %+v, want version 1 under kek-new", st)
	}
	after := storedRecord(t, stores, "acme", "").Versions[0]
	if after.ProviderID != "kek-new" || bytes.Equal(after.WrappedKey, before.WrappedKey) {
		t.Fatalf("record names %q, wrapped key changed = %v; want kek-new and a new wrapping",
			after.ProviderID, !bytes.Equal(after.WrappedKey, before.WrappedKey))
	}
	if !after.CreatedAt.Equal(before.CreatedAt) {
		t.Errorf("created_at moved from %v to %v", before.CreatedAt, after.CreatedAt)
	}

	// The old wrapping key is no longer needed at all.
	assertOpens(t, kekKeyring(t, stores, kekNew), "", sealed, "before")

	// Already under the configured provider: wrapped again all the same.
	if _, err := kekKeyring(t, stores, kekNew).RewrapKey(ctx, "acme", "", 1); err != nil {
		t.Fatalf("second RewrapKey: %v", err)
	}
	if again := storedRecord(t, stores, "acme", "").Versions[0]; bytes.Equal(again.WrappedKey, after.WrappedKey) {
		t.Error("a rewrap under the same provider kept the old wrapping")
	}
	assertOpens(t, kekKeyring(t, stores, kekNew), "", sealed, "before")
}

func TestRewrapKey_OfTwoConcurrentReplacementsOneWins(t *testing.T) {
	stores := newTenantStores()
	kekOld, kekNew := &recordingKEK{id: "kek-old"}, &recordingKEK{id: "kek-new"}
	sealed := mustEncryptUnder(t, kekKeyring(t, stores, kekOld), "", "raced")

	// Both callers have read the record once both are inside Wrap. A third
	// arrival -- a retry -- is let through, and fails the count below.
	var mu sync.Mutex
	arrived, both := 0, make(chan struct{})
	kekNew.onWrap = func() {
		mu.Lock()
		if arrived++; arrived == 2 {
			close(both)
		}
		mu.Unlock()
		<-both
	}
	refs := []string{"ref-a", "ref-b"}
	statuses, errs := make([]*Status, 2), make([]error, 2)
	var wg sync.WaitGroup
	for i, ref := range refs {
		k := kekKeyringRef(t, stores, ref, kekNew, kekOld)
		wg.Go(func() { statuses[i], errs[i] = k.RewrapKey(context.Background(), "acme", "", 1) })
	}
	wg.Wait()

	winner := 0
	if errs[0] != nil {
		winner = 1
	}
	var lost *ConcurrentUpdateError
	if errs[winner] != nil || !errors.As(errs[1-winner], &lost) || lost.Attempts != 1 || lost.TenantID != "acme" {
		t.Fatalf("errors = %v; want one nil and one *ConcurrentUpdateError after 1 attempt", errs)
	}
	if statuses[1-winner] != nil {
		t.Errorf("the losing call returned a status: %+v", statuses[1-winner])
	}
	if arrived != 2 {
		t.Errorf("Wrap was called %d times, want 2: a lost replacement is not retried", arrived)
	}
	v := storedRecord(t, stores, "acme", "").Versions[0]
	if v.KeyRef != refs[winner] || !bytes.Equal(v.WrappedKey, kekNew.lastWrapped(refs[winner])) {
		t.Fatalf("record names %q, want the winner's wrapping under %q", v.KeyRef, refs[winner])
	}
	assertOpens(t, kekKeyring(t, stores, kekNew), "", sealed, "raced")
}

func TestRewrapKey_FailsWhenTheRecordChangedUnderneath(t *testing.T) {
	ctx := context.Background()
	// during runs change while RewrapKey is held inside Wrap, after its read.
	during := func(t *testing.T, stores *tenantStores, kekOld *recordingKEK, keyName string, change func()) {
		t.Helper()
		kekNew := &recordingKEK{id: "kek-new", onWrap: change}
		st, err := kekKeyring(t, stores, kekNew, kekOld).RewrapKey(ctx, "acme", keyName, 1)
		var lost *ConcurrentUpdateError
		if !errors.As(err, &lost) || lost.Attempts != 1 || st != nil {
			t.Fatalf("RewrapKey = %+v, %v; want *ConcurrentUpdateError after 1 attempt", st, err)
		}
	}

	t.Run("rotate", func(t *testing.T) {
		stores, kekOld := newTenantStores(), &recordingKEK{id: "kek-old"}
		k := kekKeyring(t, stores, kekOld)
		sealed := mustEncryptUnder(t, k, "", "v1")
		during(t, stores, kekOld, "", func() {
			if _, err := k.Rotate(ctx, "acme"); err != nil {
				t.Errorf("Rotate: %v", err)
			}
		})
		rec := storedRecord(t, stores, "acme", "")
		if rec.Current != 2 || len(rec.Versions) != 2 || rec.Versions[0].ProviderID != "kek-old" {
			t.Fatalf("record = current %d, %d versions, v1 under %q; want the rotated record untouched",
				rec.Current, len(rec.Versions), rec.Versions[0].ProviderID)
		}
		assertOpens(t, k, "", sealed, "v1")
		next := mustEncryptUnder(t, k, "", "v2")
		if next.Version != 2 {
			t.Fatalf("encrypted under version %d, want 2", next.Version)
		}
		assertOpens(t, k, "", next, "v2")
	})

	t.Run("destroy", func(t *testing.T) {
		stores, kekOld := newTenantStores(), &recordingKEK{id: "kek-old"}
		k := kekKeyring(t, stores, kekOld)
		mustCreateKey(t, k, "acme", "orders")
		during(t, stores, kekOld, "orders", func() {
			if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
				t.Errorf("DestroyKey: %v", err)
			}
		})
		rec := storedRecord(t, stores, "acme", "orders")
		if rec.DestroyedAt == nil || len(rec.Versions[0].WrappedKey) != 0 {
			t.Fatal("a rewrap that raced a destroy brought the key back")
		}
	})
}

func TestRewrapKey_AFailedWrapLeavesTheRecordUntouched(t *testing.T) {
	for name, tc := range map[string]struct {
		kekNew     *recordingKEK
		unwrapErr  error
		withoutOld bool
		cause      error
	}{
		"wrap fails":              {kekNew: &recordingKEK{id: "kek-new", wrapErr: errKEKDown}, cause: errKEKDown},
		"wrap returns nothing":    {kekNew: &recordingKEK{id: "kek-new", emptyWrap: true}},
		"unwrap fails":            {kekNew: &recordingKEK{id: "kek-new"}, unwrapErr: errKEKDown, cause: errKEKDown},
		"old provider is missing": {kekNew: &recordingKEK{id: "kek-new"}, withoutOld: true},
	} {
		t.Run(name, func(t *testing.T) {
			stores, kekOld := newTenantStores(), &recordingKEK{id: "kek-old"}
			minted := kekKeyring(t, stores, kekOld)
			sealed := mustEncryptUnder(t, minted, "", "kept")
			before := bytes.Clone(rawRecord(t, stores, "acme", ""))

			others := []keywrap.Provider{kekOld}
			if tc.withoutOld {
				others = nil
			}
			kekOld.unwrapErr = tc.unwrapErr
			st, err := kekKeyring(t, stores, tc.kekNew, others...).RewrapKey(context.Background(), "acme", "", 1)
			var failed *KeyWrapFailedError
			if !errors.As(err, &failed) || failed.TenantID != "acme" || failed.Version != 1 || st != nil {
				t.Fatalf("RewrapKey = %+v, %v; want *KeyWrapFailedError for acme version 1", st, err)
			}
			if tc.cause != nil && !errors.Is(failed.Err, tc.cause) {
				t.Errorf("cause = %v, want %v", failed.Err, tc.cause)
			}
			if !bytes.Equal(before, rawRecord(t, stores, "acme", "")) {
				t.Fatal("a failed rewrap changed the record")
			}
			kekOld.unwrapErr = nil
			assertOpens(t, minted, "", sealed, "kept")
		})
	}

	// A configured provider the registry does not hold fails after the unwrap.
	t.Run("configured provider is missing", func(t *testing.T) {
		stores, kekOld := newTenantStores(), &recordingKEK{id: "kek-old"}
		k := kekKeyring(t, stores, kekOld)
		mustEncryptUnder(t, k, "", "kept")
		before := bytes.Clone(rawRecord(t, stores, "acme", ""))
		k.providerID = "kek-gone"
		var failed *KeyWrapFailedError
		if _, err := k.RewrapKey(context.Background(), "acme", "", 1); !errors.As(err, &failed) {
			t.Fatalf("RewrapKey: %v, want *KeyWrapFailedError", err)
		}
		if !bytes.Equal(before, rawRecord(t, stores, "acme", "")) {
			t.Fatal("a failed rewrap changed the record")
		}
	})
}

func TestRewrapKey_RetiredVersionUnknownVersionAndDestroyedKey(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := kekKeyring(t, stores, &recordingKEK{id: "kek"})
	mustEncryptUnder(t, k, "", "v1")
	if _, err := k.Rotate(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Retire(ctx, "acme", 1); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"orders", "gone"} {
		mustCreateKey(t, k, "acme", name)
	}
	if _, err := k.DestroyKey(ctx, "acme", "gone"); err != nil {
		t.Fatal(err)
	}

	for name, tc := range map[string]struct {
		tenant, key string
		version     uint64
		want        error
	}{
		"retired version":              {"acme", "", 1, &VersionRetiredError{TenantID: "acme", Version: 1}},
		"unknown version":              {"acme", "", 9, &UnknownVersionError{TenantID: "acme", Version: 9}},
		"unknown version, named key":   {"acme", "orders", 2, &UnknownVersionError{TenantID: "acme", Version: 2}},
		"tenant without a keyring":     {"globex", "", 1, &UnknownVersionError{TenantID: "globex", Version: 1}},
		"destroyed key":                {"acme", "gone", 1, &KeyDestroyedError{TenantID: "acme", KeyName: "gone"}},
		"destroyed key, other version": {"acme", "gone", 7, &KeyDestroyedError{TenantID: "acme", KeyName: "gone"}},
		"unknown key":                  {"acme", "nope", 1, &UnknownKeyError{TenantID: "acme", KeyName: "nope"}},
		"another tenant's key":         {"globex", "orders", 1, &UnknownKeyError{TenantID: "globex", KeyName: "orders"}},
		"version 0":                    {"acme", "", 0, &InvalidInputError{Op: "RewrapKey", Field: "version"}},
		"no tenant":                    {"", "", 1, &InvalidInputError{Op: "RewrapKey", Field: "tenant ID"}},
	} {
		t.Run(name, func(t *testing.T) {
			st, err := k.RewrapKey(ctx, tc.tenant, tc.key, tc.version)
			if st != nil || !reflect.DeepEqual(err, tc.want) {
				t.Fatalf("RewrapKey = %+v, %T %v; want %T %v", st, err, err, tc.want, tc.want)
			}
		})
	}
	var invalid *InvalidInputError
	if _, err := k.RewrapKey(ctx, "acme", "a/b", 1); !errors.As(err, &invalid) || invalid.Field != "key name" {
		t.Errorf("RewrapKey of key a/b: %v, want *InvalidInputError for the key name", err)
	}
	if rawRecord(t, stores, "globex", "") != nil || rawRecord(t, stores, "acme", "nope") != nil {
		t.Error("a refused rewrap created a record")
	}
}

func TestRewrapKey_ADisabledKeyIsRewrapped(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	kekOld, kekNew := &recordingKEK{id: "kek-old"}, &recordingKEK{id: "kek-new"}
	k := kekKeyring(t, stores, kekOld)
	mustCreateKey(t, k, "acme", "orders")
	disabled, err := k.DisableKey(ctx, "acme", "orders")
	if err != nil {
		t.Fatal(err)
	}

	st, err := kekKeyring(t, stores, kekNew, kekOld).RewrapKey(ctx, "acme", "orders", 1)
	if err != nil {
		t.Fatalf("RewrapKey of a disabled key: %v", err)
	}
	if st.KeyName != "orders" || st.Versions[0].ProviderID != "kek-new" ||
		st.DisabledAt == nil || !st.DisabledAt.Equal(*disabled.DisabledAt) {
		t.Fatalf("status = %+v, want orders under kek-new, still disabled since %v", st, disabled.DisabledAt)
	}
	v := storedRecord(t, stores, "acme", "orders").Versions[0]
	if v.ProviderID != "kek-new" || !bytes.Equal(v.WrappedKey, kekNew.lastWrapped("acme")) {
		t.Fatalf("record names %q, want the kek-new wrapping", v.ProviderID)
	}
	if _, err := k.EncryptKey(ctx, "acme", "orders", []byte("x"), nil); !errors.Is(err, ErrKeyDisabled) {
		t.Errorf("EncryptKey after the rewrap: %v, want ErrKeyDisabled", err)
	}
}

func TestRewrapKey_DefaultKeyringAndNamedKey(t *testing.T) {
	ctx := context.Background()
	names := []string{"", "orders", "audit"}
	for _, target := range names {
		t.Run("rewrap "+target, func(t *testing.T) {
			stores := newTenantStores()
			kekOld, kekNew := &recordingKEK{id: "kek-old"}, &recordingKEK{id: "kek-new"}
			k := kekKeyring(t, stores, kekOld)
			sealed, before := map[string]*Sealed{}, map[string][]byte{}
			for _, name := range names {
				if name != "" {
					mustCreateKey(t, k, "acme", name)
				}
				sealed[name] = mustEncryptUnder(t, k, name, "under "+name)
			}
			// A second version, so only one of the two is rewrapped.
			var err error
			if target == "" {
				_, err = k.Rotate(ctx, "acme")
			} else {
				_, err = k.RotateKey(ctx, "acme", target)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range names {
				before[name] = bytes.Clone(rawRecord(t, stores, "acme", name))
			}

			both := kekKeyring(t, stores, kekNew, kekOld)
			st, err := both.RewrapKey(ctx, "acme", target, 1)
			if err != nil {
				t.Fatalf("RewrapKey(%q): %v", target, err)
			}
			if st.KeyName != target || st.Current != 2 || len(st.Versions) != 2 ||
				st.Versions[0].ProviderID != "kek-new" || st.Versions[1].ProviderID != "kek-old" {
				t.Fatalf("status = %+v, want only version 1 of %q under kek-new", st, target)
			}
			for _, name := range names {
				if changed := !bytes.Equal(before[name], rawRecord(t, stores, "acme", name)); changed != (name == target) {
					t.Errorf("record of %q changed = %v after a rewrap of %q", name, changed, target)
				}
				assertOpens(t, both, name, sealed[name], "under "+name)
			}
		})
	}
}

func TestRewrapKey_ReturnsNoKeyMaterial(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	kekOld, kekNew := &recordingKEK{id: "kek-old"}, &recordingKEK{id: "kek-new"}
	mustCreateKey(t, kekKeyring(t, stores, kekOld), "acme", "orders")
	before := storedRecord(t, stores, "acme", "orders").Versions[0].WrappedKey

	k := kekKeyring(t, stores, kekNew, kekOld)
	st, err := k.RewrapKey(ctx, "acme", "orders", 1)
	if err != nil {
		t.Fatal(err)
	}
	statusJSON, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	after := storedRecord(t, stores, "acme", "orders").Versions[0].WrappedKey
	kekNew.wrapErr = errKEKDown
	_, failed := k.RewrapKey(ctx, "acme", "orders", 1)
	if failed == nil {
		t.Fatal("RewrapKey succeeded with a failing provider")
	}

	if len(kekOld.seen) != 1 || len(kekNew.seen) != 1 || !bytes.Equal(kekOld.seen[0], kekNew.seen[0]) {
		t.Fatal("the new provider was not handed the key the old one wrapped")
	}
	for what, secret := range map[string][]byte{"raw key": kekNew.seen[0][len(defaultHeader()):], "old wrapped key": before, "new wrapped key": after} {
		for where, out := range map[string][]byte{"status": statusJSON, "error": []byte(failed.Error())} {
			if bytes.Contains(out, secret) || bytes.Contains(out, []byte(base64.StdEncoding.EncodeToString(secret))) {
				t.Errorf("the %s carries the %s: %s", where, what, out)
			}
		}
	}
	// Unwrapped for the successful and for the failed call, wiped after both.
	unwrapped := append(kekOld.unwrapped, kekNew.unwrapped...)
	if len(unwrapped) != 2 {
		t.Fatalf("keys unwrapped = %d, want 2", len(unwrapped))
	}
	for i, key := range unwrapped {
		if len(key) != len(defaultHeader())+KeySize || !bytes.Equal(key, make([]byte, len(key))) {
			t.Errorf("unwrapped key %d was not wiped", i)
		}
	}
}

// inPlaceKEK wraps by overwriting the key it is handed and returns that very
// slice, which keywrap.Provider does not forbid. It is deterministic.
type inPlaceKEK struct{ id string }

func (p inPlaceKEK) ProviderID() string { return p.id }

func (p inPlaceKEK) Wrap(_ context.Context, _ string, key []byte) ([]byte, error) {
	for i := range key {
		key[i] ^= 0x5a
	}
	return key, nil
}

func (p inPlaceKEK) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	return p.Wrap(ctx, keyRef, bytes.Clone(wrapped))
}

func TestRewrapKey_AProviderThatWrapsInPlaceKeepsTheKey(t *testing.T) {
	stores := newTenantStores()
	kekOld, kekNew := &recordingKEK{id: "kek-old"}, inPlaceKEK{id: "kek-new"}
	sealed := mustEncryptUnder(t, kekKeyring(t, stores, kekOld), "", "before")

	k := kekKeyring(t, stores, kekNew, kekOld)
	if _, err := k.RewrapKey(context.Background(), "acme", "", 1); err != nil {
		t.Fatalf("RewrapKey: %v", err)
	}
	if v := storedRecord(t, stores, "acme", "").Versions[0]; bytes.Equal(v.WrappedKey, make([]byte, len(v.WrappedKey))) {
		t.Error("the stored wrapping was wiped with the key buffer")
	}
	assertOpens(t, k, "", sealed, "before")
}

// deterministicKEK returns the same wrapping for the same key and reference.
type deterministicKEK struct {
	id     string
	onWrap func()
}

func (p *deterministicKEK) ProviderID() string { return p.id }

func (p *deterministicKEK) Wrap(ctx context.Context, keyRef string, key []byte) ([]byte, error) {
	if p.onWrap != nil {
		p.onWrap()
	}
	return inPlaceKEK{}.Wrap(ctx, keyRef, bytes.Clone(key))
}

func (p *deterministicKEK) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	return inPlaceKEK{}.Unwrap(ctx, keyRef, wrapped)
}

func TestRewrapKey_ADeterministicProviderStillHasOneWinner(t *testing.T) {
	stores := newTenantStores()
	kek := &deterministicKEK{id: "kek"}
	k := kekKeyring(t, stores, kek)
	sealed := mustEncryptUnder(t, k, "", "raced")
	before := bytes.Clone(rawRecord(t, stores, "acme", ""))

	// Both callers have read the record once both are inside Wrap.
	var mu sync.Mutex
	arrived, both := 0, make(chan struct{})
	kek.onWrap = func() {
		mu.Lock()
		if arrived++; arrived == 2 {
			close(both)
		}
		mu.Unlock()
		<-both
	}
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() { _, errs[i] = k.RewrapKey(context.Background(), "acme", "", 1) })
	}
	wg.Wait()

	loser := errs[0]
	if loser == nil {
		loser = errs[1]
	}
	var lost *ConcurrentUpdateError
	if (errs[0] == nil) == (errs[1] == nil) || !errors.As(loser, &lost) {
		t.Fatalf("errors = %v; want one nil and one *ConcurrentUpdateError", errs)
	}
	if bytes.Equal(before, rawRecord(t, stores, "acme", "")) {
		t.Error("the winning rewrap wrote the bytes it read")
	}
	assertOpens(t, k, "", sealed, "raced")
}

// TestRewrapKey_TheRevisionIsCompatibleBothWays: a record stored before the
// revision existed is read and rewrapped, other changes keep the revision, and
// a reader that does not know the field still decodes the record.
func TestRewrapKey_TheRevisionIsCompatibleBothWays(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := kekKeyring(t, stores, &deterministicKEK{id: "kek"})
	sealed := mustEncryptUnder(t, k, "", "kept")
	if raw := rawRecord(t, stores, "acme", ""); bytes.Contains(raw, []byte(`"revision"`)) {
		t.Fatalf("a record never rewrapped carries a revision: %s", raw)
	}
	for want := uint64(1); want <= 2; want++ {
		if _, err := k.RewrapKey(ctx, "acme", "", 1); err != nil {
			t.Fatalf("RewrapKey: %v", err)
		}
		if got := storedRecord(t, stores, "acme", "").Revision; got != want {
			t.Fatalf("revision = %d, want %d", got, want)
		}
	}
	if _, err := k.Rotate(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	rec := storedRecord(t, stores, "acme", "")
	if rec.Revision != 2 || rec.Format != recordFormat {
		t.Fatalf("after a rotate: revision %d, format %d; want 2 and %d", rec.Revision, rec.Format, recordFormat)
	}
	assertOpens(t, k, "", sealed, "kept")

	// The record as a binary without the revision declares it.
	var old struct {
		Format      int             `json:"format"`
		Current     uint64          `json:"current"`
		Versions    []versionRecord `json:"versions"`
		Name        string          `json:"name,omitempty"`
		DisabledAt  *time.Time      `json:"disabled_at,omitempty"`
		DestroyedAt *time.Time      `json:"destroyed_at,omitempty"`
	}
	if err := json.Unmarshal(rawRecord(t, stores, "acme", ""), &old); err != nil {
		t.Fatalf("a reader without the revision: %v", err)
	}
	if old.Format != rec.Format || old.Current != rec.Current || !reflect.DeepEqual(old.Versions, rec.Versions) {
		t.Fatalf("a reader without the revision sees %+v, want %+v", old, rec)
	}
}

// countingKEK counts every call it receives.
type countingKEK struct {
	recordingKEK
	calls int
}

func (p *countingKEK) Wrap(ctx context.Context, keyRef string, key []byte) ([]byte, error) {
	p.calls++
	return p.recordingKEK.Wrap(ctx, keyRef, key)
}

func (p *countingKEK) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	p.calls++
	return p.recordingKEK.Unwrap(ctx, keyRef, wrapped)
}

func TestRewrapKey_RefusesADestinationTheRecordCannotHold(t *testing.T) {
	for name, tc := range map[string]struct {
		id      string
		refFunc func(string) string
		reason  string
	}{
		"key reference is not UTF-8": {"kek-new", func(string) string { return "tenant-\xff" }, "UTF-8"},
		"provider ID is not UTF-8":   {"kek-\xff", func(string) string { return "acme-new" }, "UTF-8"},
		"empty key reference":        {"kek-new", func(string) string { return "" }, "empty key reference"},
	} {
		t.Run(name, func(t *testing.T) {
			stores, kekOld := newTenantStores(), &countingKEK{recordingKEK: recordingKEK{id: "kek-old"}}
			minted := kekKeyring(t, stores, kekOld)
			sealed := mustEncryptUnder(t, minted, "", "kept")
			before := bytes.Clone(rawRecord(t, stores, "acme", ""))
			oldCalls := kekOld.calls

			kekNew := &countingKEK{recordingKEK: recordingKEK{id: tc.id}}
			st, err := kekKeyringRefFunc(t, stores, tc.refFunc, kekNew, kekOld).RewrapKey(context.Background(), "acme", "", 1)
			var failed *KeyWrapFailedError
			if !errors.As(err, &failed) || st != nil {
				t.Fatalf("RewrapKey = %+v, %v; want *KeyWrapFailedError", st, err)
			}
			if !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("error %q does not say %q", err, tc.reason)
			}
			// Refused before either provider is called: the source provider
			// never unwraps the key for a destination already known bad.
			if kekNew.calls != 0 {
				t.Errorf("the destination provider saw %d calls, want none", kekNew.calls)
			}
			if kekOld.calls != oldCalls {
				t.Errorf("the source provider saw %d calls during the refused rewrap, want none", kekOld.calls-oldCalls)
			}
			if !bytes.Equal(before, rawRecord(t, stores, "acme", "")) {
				t.Fatal("a refused rewrap changed the record")
			}
			assertOpens(t, minted, "", sealed, "kept")
		})
	}
}

// TestWrap_NotActiveIsReturnedAsItself: a wrap the cluster does not allow yet
// is no wrapping failure. It reaches the caller as the refusal it is, and the
// stored record stays as it was.
func TestWrap_NotActiveIsReturnedAsItself(t *testing.T) {
	ctx := context.Background()
	stores, kek := newTenantStores(), &recordingKEK{id: "kek"}
	k := kekKeyring(t, stores, kek)
	sealed := mustEncryptUnder(t, k, "", "kept")
	before := bytes.Clone(rawRecord(t, stores, "acme", ""))
	refusal := &feature.NotActiveError{Feature: "a-feature"}
	kek.wrapErr = refusal

	for name, call := range map[string]func() error{
		"rotate":    func() error { _, err := k.Rotate(ctx, "acme"); return err },
		"rewrap":    func() error { _, err := k.RewrapKey(ctx, "acme", "", 1); return err },
		"first use": func() error { _, err := k.Encrypt(ctx, "globex", []byte("v"), nil); return err },
	} {
		if err := call(); err != error(refusal) {
			t.Errorf("%s: err = %T (%v), want the *feature.NotActiveError itself", name, err, err)
		}
	}
	if !bytes.Equal(before, rawRecord(t, stores, "acme", "")) {
		t.Fatal("a refused wrap changed the record")
	}
	assertOpens(t, k, "", sealed, "kept")
}

// leakError is a provider error whose text holds the key it was handed.
type leakError struct{ key []byte }

func (e *leakError) Error() string {
	return "rejected input " + string(e.key) + " hex " + hex.EncodeToString(e.key) +
		" base64 " + base64.StdEncoding.EncodeToString(e.key)
}

// Is matches errKEKDown.
func (e *leakError) Is(target error) bool { return target == errKEKDown }

// leakingKEK fails with a leakError in Wrap, in Unwrap, or in neither.
type leakingKEK struct {
	recordingKEK
	leakWrap, leakUnwrap bool
	leaked               []byte
}

func (p *leakingKEK) Wrap(ctx context.Context, keyRef string, key []byte) ([]byte, error) {
	if p.leakWrap {
		p.leaked = bytes.Clone(key)
		return nil, &leakError{key: p.leaked}
	}
	return p.recordingKEK.Wrap(ctx, keyRef, key)
}

func (p *leakingKEK) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	key, err := p.recordingKEK.Unwrap(ctx, keyRef, wrapped)
	if err == nil && p.leakUnwrap {
		p.leaked = bytes.Clone(key)
		return nil, &leakError{key: p.leaked}
	}
	return key, err
}

func TestKeyWrapFailedError_TextOmitsTheProvidersError(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		leakWrap, leakUnwrap bool
		call                 func(*Keyring, *Sealed) error
	}{
		"rewrap, wrap fails": {leakWrap: true, call: func(k *Keyring, _ *Sealed) error {
			_, err := k.RewrapKey(ctx, "acme", "", 1)
			return err
		}},
		"rewrap, unwrap fails": {leakUnwrap: true, call: func(k *Keyring, _ *Sealed) error {
			_, err := k.RewrapKey(ctx, "acme", "", 1)
			return err
		}},
		"rotate": {leakWrap: true, call: func(k *Keyring, _ *Sealed) error {
			_, err := k.Rotate(ctx, "acme")
			return err
		}},
		"decrypt": {leakUnwrap: true, call: func(k *Keyring, sealed *Sealed) error {
			_, err := k.Decrypt(ctx, "acme", sealed.Ciphertext, nil)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			stores, kek := newTenantStores(), &leakingKEK{recordingKEK: recordingKEK{id: "kek"}}
			k := kekKeyring(t, stores, kek)
			sealed := mustEncryptUnder(t, k, "", "secret")
			kek.leakWrap, kek.leakUnwrap = tc.leakWrap, tc.leakUnwrap

			err := tc.call(k, sealed)
			var failed *KeyWrapFailedError
			var cause *leakError
			if !errors.As(err, &failed) || !errors.As(err, &cause) || !errors.Is(err, errKEKDown) || !errors.Is(err, ErrKeyWrapFailed) {
				t.Fatalf("err = %T, want *KeyWrapFailedError that keeps the provider's error as its cause", err)
			}
			if want := len(defaultHeader()) + KeySize; len(kek.leaked) != want {
				t.Fatalf("the provider error held %d key bytes, want %d", len(kek.leaked), want)
			}
			key := kek.leaked[len(defaultHeader()):]
			for form, secret := range map[string]string{
				"raw":    string(key),
				"hex":    hex.EncodeToString(key),
				"base64": base64.StdEncoding.EncodeToString(kek.leaked),
				"text":   "rejected input",
			} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("the error text carries the provider's error (%s)", form)
				}
			}
		})
	}
}
