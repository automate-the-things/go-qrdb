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
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestErrorsMatchTheirClassAndNameTheirSubject pins the contract transports
// rely on: each typed error matches exactly its sentinel class, unwraps to its
// cause, and says what it is about.
func TestErrorsMatchTheirClassAndNameTheirSubject(t *testing.T) {
	cause := errors.New("cause")
	cases := []struct {
		err      error
		class    error
		contains string
		unwraps  bool
	}{
		{&InvalidInputError{Op: "Encrypt", Field: "tenant ID"}, ErrInvalidInput, "tenant ID", false},
		{&CrossTenantError{CallerTenant: "a", RequestedTenant: "b"}, ErrCrossTenant, `"b"`, false},
		{&MalformedCiphertextError{Reason: "too short"}, ErrMalformedCiphertext, "too short", false},
		{&AuthenticationFailedError{TenantID: "a", Version: 3, Err: cause}, ErrAuthenticationFailed, "version 3", true},
		{&UnknownVersionError{TenantID: "a", Version: 9}, ErrUnknownVersion, "9", false},
		{&VersionRetiredError{TenantID: "a", Version: 2}, ErrVersionRetired, "retired", false},
		{&RetireCurrentVersionError{TenantID: "a", Version: 4}, ErrRetireCurrentVersion, "rotate first", false},
		{&KeyringUnavailableError{TenantID: "a", Err: cause}, ErrKeyringUnavailable, "cause", true},
		{&CorruptKeyringError{TenantID: "a", Err: cause}, ErrCorruptKeyring, "corrupt", true},
		{&ConcurrentUpdateError{TenantID: "a", Attempts: 16}, ErrConcurrentUpdate, "16", false},
		{&CryptoError{Op: "encrypt", Err: cause}, ErrCrypto, "encrypt", true},
		{&LegacyKeyringFormatError{TenantID: "a", Format: 1}, ErrLegacyKeyringFormat, "format 1", false},
		{&KeyDirNotConfiguredError{}, ErrKeyDirNotConfigured, "software", false},
		{&KeyWrapFailedError{TenantID: "a", Version: 2, Err: cause}, ErrKeyWrapFailed, "version 2", true},
		{&InvalidInputError{Op: "CreateKey", Field: "key name", Reason: "is longer than 128 bytes"}, ErrInvalidInput, "key name is longer than 128 bytes", false},
		{&UnknownKeyError{TenantID: "a", KeyName: "orders"}, ErrUnknownKey, `"orders"`, false},
		{&KeyExistsError{TenantID: "a", KeyName: "orders"}, ErrKeyExists, `"orders"`, false},
		{&KeyDisabledError{TenantID: "a", KeyName: "orders", DisabledAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}, ErrKeyDisabled, "2026-01-02T03:04:05Z", false},
		{&KeyDestroyedError{TenantID: "a", KeyName: "orders"}, ErrKeyDestroyed, `"orders"`, false},
		{&UnsupportedError{Op: "CreateKey"}, ErrUnsupported, "CreateKey", false},
	}
	all := []error{
		ErrInvalidInput, ErrCrossTenant, ErrMalformedCiphertext, ErrAuthenticationFailed,
		ErrUnknownVersion, ErrVersionRetired, ErrRetireCurrentVersion, ErrKeyringUnavailable,
		ErrCorruptKeyring, ErrConcurrentUpdate, ErrCrypto,
		ErrLegacyKeyringFormat, ErrKeyDirNotConfigured, ErrKeyWrapFailed,
		ErrUnknownKey, ErrKeyExists, ErrKeyDisabled, ErrKeyDestroyed, ErrUnsupported,
	}
	for _, c := range cases {
		if !strings.Contains(c.err.Error(), c.contains) {
			t.Errorf("%T: %q does not mention %q", c.err, c.err.Error(), c.contains)
		}
		for _, s := range all {
			if got := errors.Is(c.err, s); got != (s == c.class) {
				t.Errorf("%T: errors.Is(%v) = %v", c.err, s, got)
			}
		}
		if got := errors.Is(c.err, cause); got != c.unwraps {
			t.Errorf("%T: unwraps to cause = %v, want %v", c.err, got, c.unwraps)
		}
	}
	se := &StoreError{TenantID: "a", Op: "read", Err: cause}
	if !errors.Is(se, cause) || !strings.Contains(se.Error(), "read") {
		t.Errorf("StoreError = %q", se.Error())
	}
	if (&AtomicStoreRequiredError{}).Error() == "" {
		t.Error("AtomicStoreRequiredError has no message")
	}
	if (&CorruptKeyringError{TenantID: "a"}).Error() == "" {
		t.Error("CorruptKeyringError without cause has no message")
	}
	// KeyWrapFailedError omits the version segment when it names a NEW
	// version not yet minted (wrapKey's own failure path uses Version 0).
	if got := (&KeyWrapFailedError{TenantID: "a", Err: cause}).Error(); strings.Contains(got, "version") {
		t.Errorf("KeyWrapFailedError with no version = %q, want no \"version\" mention", got)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("no entropy") }

func TestKeyGenerationFailureIsACryptoError(t *testing.T) {
	k, _ := newTestKeyring(t)
	k.random = failingReader{}
	if _, err := k.Encrypt(context.Background(), "acme", []byte("x"), nil); !errors.Is(err, ErrCrypto) {
		t.Fatalf("err = %v, want ErrCrypto", err)
	}
}

// faultStore fails the chosen verb.
type faultStore struct {
	*kvstore.MemoryKVStore
	getErr, writeErr error
	casLoses         bool
}

func (f *faultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *faultStore) PutIfAbsent(ctx context.Context, key string, v []byte) (bool, error) {
	if f.writeErr != nil {
		return false, f.writeErr
	}
	return f.MemoryKVStore.PutIfAbsent(ctx, key, v)
}

func (f *faultStore) CompareAndSwap(ctx context.Context, key string, old, next []byte) (bool, error) {
	if f.writeErr != nil {
		return false, f.writeErr
	}
	if f.casLoses {
		return false, nil
	}
	return f.MemoryKVStore.CompareAndSwap(ctx, key, old, next)
}

type fixedResolver struct{ s kvstore.KVStore }

func (r fixedResolver) Resolve(context.Context, string) (kvstore.KVStore, error) { return r.s, nil }

func newFaultKeyring(t *testing.T) (*Keyring, *faultStore) {
	t.Helper()
	fs := &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	k, err := NewKeyring(fixedResolver{fs}, WithKeyWrapRegistry(testKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	return k, fs
}

func TestStoreReadFailureIsReported(t *testing.T) {
	k, fs := newFaultKeyring(t)
	boom := errors.New("raft unavailable")
	fs.getErr = boom
	ctx := context.Background()
	for op, err := range map[string]error{
		"status":  second(k.Status(ctx, "acme")),
		"encrypt": second(k.Encrypt(ctx, "acme", []byte("x"), nil)),
		"rotate":  second(k.Rotate(ctx, "acme")),
		"retire":  second(k.Retire(ctx, "acme", 1)),
		"decrypt": second(k.Decrypt(ctx, "acme", validLookingCiphertext(), nil)),
	} {
		var se *StoreError
		if !errors.As(err, &se) || !errors.Is(err, boom) {
			t.Errorf("%s: err = %v, want *StoreError wrapping the cause", op, err)
		}
	}
}

func TestStoreWriteFailureIsReported(t *testing.T) {
	k, fs := newFaultKeyring(t)
	boom := errors.New("not leader")
	fs.writeErr = boom
	if _, err := k.Encrypt(context.Background(), "acme", []byte("x"), nil); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the write cause", err)
	}
}

func TestSustainedCASLossIsConcurrentUpdate(t *testing.T) {
	k, fs := newFaultKeyring(t)
	ctx := context.Background()
	mustEncrypt(t, k, "acme", []byte("x"), nil)
	fs.casLoses = true
	if _, err := k.Rotate(ctx, "acme"); !errors.Is(err, ErrConcurrentUpdate) {
		t.Fatalf("err = %v, want ErrConcurrentUpdate", err)
	}
}

func TestRetireRejectsVersionZero(t *testing.T) {
	k, _ := newTestKeyring(t)
	if _, err := k.Retire(context.Background(), "acme", 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("err = %v, want ErrInvalidInput", err)
	}
}

func TestParseVersionRejectsZero(t *testing.T) {
	ct := validLookingCiphertext()
	for i := headerVersionOffset; i < headerLen; i++ {
		ct[i] = 0
	}
	if _, err := parseCiphertext(ct, ""); !errors.Is(err, ErrMalformedCiphertext) {
		t.Fatalf("err = %v, want ErrMalformedCiphertext", err)
	}
}

// TestRecordsViolatingInvariantsAreCorrupt: a record that decodes but breaks
// an invariant (wrong format, no versions, unusable current key) is refused
// rather than used.
func TestRecordsViolatingInvariantsAreCorrupt(t *testing.T) {
	header := `"header":"` + base64.StdEncoding.EncodeToString(defaultHeader()) + `"`
	for name, raw := range map[string]string{
		"no current":     `{"format":3,"current":2,"versions":[{"version":1,` + header + `,"wrapped_key":"AAAA","provider_id":"software","key_ref":"acme"}]}`,
		"no provider":    `{"format":3,"current":1,"versions":[{"version":1,` + header + `,"wrapped_key":"AAAA","key_ref":"acme"}]}`,
		"no key ref":     `{"format":3,"current":1,"versions":[{"version":1,` + header + `,"wrapped_key":"AAAA","provider_id":"software"}]}`,
		"no wrapped key": `{"format":3,"current":1,"versions":[{"version":1,` + header + `,"provider_id":"software","key_ref":"acme"}]}`,
	} {
		k, stores := newTestKeyring(t)
		ctx := context.Background()
		store, _ := stores.Resolve(ctx, "acme")
		if err := store.Put(ctx, keyringStoreKey, []byte(raw)); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Status(ctx, "acme"); !errors.Is(err, ErrCorruptKeyring) {
			t.Errorf("%s: err = %v, want ErrCorruptKeyring", name, err)
		}
	}
}

// defaultHeader is the stored form of the algorithm header of a new version.
func defaultHeader() []byte {
	b, err := algparams.Header{AEAD: Algorithm}.MarshalBinary()
	if err != nil {
		panic(err)
	}
	return b
}

// validLookingCiphertext is a structurally valid ciphertext of key version 1
// with a body that will not authenticate under any key.
func validLookingCiphertext() []byte {
	ct := make([]byte, headerLen)
	copy(ct, ciphertextMagic)
	ct[4] = ciphertextFormat
	ct[headerLen-1] = 1
	return append(append(ct, defaultHeader()...), make([]byte, gcmOverhead+4)...)
}

func second[T any](_ T, err error) error { return err }
