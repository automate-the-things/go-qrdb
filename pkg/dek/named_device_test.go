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

// This file is package dek_test because dektest imports dek.
package dek_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/dek/dektest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestDeviceImplementsNamedProvider checks dektest.Device keeps the
// dek.NamedProvider contract the keyring keeps, so service tests that run
// against the device see the same named-key behaviour.
func TestDeviceImplementsNamedProvider(t *testing.T) {
	var p dek.NamedProvider = dektest.New()
	ctx := context.Background()
	aad := []byte("aad")

	if _, err := p.CreateKey(ctx, "acme", ""); !errors.Is(err, dek.ErrInvalidInput) {
		t.Fatalf("CreateKey of the empty name err = %v, want ErrInvalidInput", err)
	}
	if _, err := p.CreateKey(ctx, "acme", "../x"); !errors.Is(err, dek.ErrInvalidInput) {
		t.Fatalf("CreateKey of an invalid name err = %v, want ErrInvalidInput", err)
	}
	if _, err := p.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, dek.ErrUnknownKey) {
		t.Fatalf("KeyStatus of an unknown name err = %v, want ErrUnknownKey", err)
	}
	for _, id := range [][2]string{{"acme", "orders"}, {"acme", "invoices"}, {"globex", "orders"}} {
		st, err := p.CreateKey(ctx, id[0], id[1])
		if err != nil || st.KeyName != id[1] || st.Current != 1 {
			t.Fatalf("CreateKey(%v) = %+v, %v", id, st, err)
		}
	}
	if _, err := p.CreateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyExists) {
		t.Fatalf("CreateKey of a taken name err = %v, want ErrKeyExists", err)
	}

	old, err := p.EncryptKey(ctx, "acme", "orders", []byte("v1"), aad)
	if err != nil {
		t.Fatalf("EncryptKey: %v", err)
	}
	for _, other := range [][2]string{{"acme", "invoices"}, {"globex", "orders"}} {
		if _, err := p.DecryptKey(ctx, other[0], other[1], old.Ciphertext, aad); !errors.Is(err, dek.ErrAuthenticationFailed) {
			t.Fatalf("acme/orders ciphertext under %v err = %v, want ErrAuthenticationFailed", other, err)
		}
	}
	if st, err := p.RotateKey(ctx, "acme", "orders"); err != nil || st.Current != 2 {
		t.Fatalf("RotateKey = %+v, %v", st, err)
	}
	if opened, err := p.DecryptKey(ctx, "acme", "orders", old.Ciphertext, aad); err != nil || string(opened.Plaintext) != "v1" || opened.Version != 1 {
		t.Fatalf("old ciphertext after rotate = %+v, %v", opened, err)
	}

	first, err := p.DisableKey(ctx, "acme", "orders")
	if err != nil || first.DisabledAt == nil {
		t.Fatalf("DisableKey = %+v, %v", first, err)
	}
	if again, err := p.DisableKey(ctx, "acme", "orders"); err != nil || !again.DisabledAt.Equal(*first.DisabledAt) {
		t.Fatalf("second DisableKey = %+v, %v; want the first timestamp", again, err)
	}
	if _, err := p.EncryptKey(ctx, "acme", "orders", []byte("x"), aad); !errors.Is(err, dek.ErrKeyDisabled) {
		t.Fatalf("EncryptKey of a disabled key err = %v, want ErrKeyDisabled", err)
	}
	if _, err := p.DecryptKey(ctx, "acme", "orders", old.Ciphertext, aad); !errors.Is(err, dek.ErrKeyDisabled) {
		t.Fatalf("DecryptKey of a disabled key err = %v, want ErrKeyDisabled", err)
	}

	if st, err := p.DestroyKey(ctx, "acme", "orders"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", st, err)
	}
	if _, err := p.RotateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyDestroyed) {
		t.Fatalf("RotateKey of a destroyed key err = %v, want ErrKeyDestroyed", err)
	}
	if _, err := p.CreateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyExists) {
		t.Fatalf("CreateKey of a destroyed name err = %v, want ErrKeyExists", err)
	}

	keys, err := p.ListKeys(ctx, "acme")
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	var names []string
	for _, ki := range keys {
		names = append(names, ki.Name)
	}
	if want := []string{"invoices", "orders"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("ListKeys names = %v, want %v", names, want)
	}
	if keys[1].DestroyedAt == nil || keys[1].ProviderID != "" {
		t.Fatalf("destroyed key info = %+v", keys[1])
	}
}

// memResolver is a StoreResolver with one MemoryKVStore per tenant.
type memResolver struct {
	mu     sync.Mutex
	stores map[string]*kvstore.MemoryKVStore
}

func (r *memResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.stores[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		r.stores[tenantID] = s
	}
	return s, nil
}

// newSoftwareKeyring is a Keyring over memory stores whose "software"
// provider holds one key file, for tenant acme.
func newSoftwareKeyring(t *testing.T) *dek.Keyring {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "acme"), bytes.Repeat([]byte{0x42}, dek.KeySize), 0o600); err != nil {
		t.Fatal(err)
	}
	k, err := dek.NewKeyring(&memResolver{stores: map[string]*kvstore.MemoryKVStore{}}, dek.WithKeyDir(dir))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	t.Cleanup(func() {
		if err := k.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return k
}

// TestDecryptKeyChecksTheKeyBeforeTheCiphertextOnBothProviders runs one
// table against the keyring and the device: a disabled, destroyed or unknown
// key refuses every ciphertext, malformed or not, with its own state's
// error, so service tests on the device see the keyring's precedence.
func TestDecryptKeyChecksTheKeyBeforeTheCiphertextOnBothProviders(t *testing.T) {
	providers := map[string]dek.NamedProvider{
		"keyring": newSoftwareKeyring(t),
		"device":  dektest.New(),
	}
	for pname, p := range providers {
		t.Run(pname, func(t *testing.T) {
			ctx := context.Background()
			for _, name := range []string{"off", "gone"} {
				if _, err := p.CreateKey(ctx, "acme", name); err != nil {
					t.Fatalf("CreateKey(%s): %v", name, err)
				}
			}
			sealed, err := p.EncryptKey(ctx, "acme", "off", []byte("x"), nil)
			if err != nil {
				t.Fatalf("EncryptKey: %v", err)
			}
			good := sealed.Ciphertext
			if _, err := p.DisableKey(ctx, "acme", "off"); err != nil {
				t.Fatalf("DisableKey: %v", err)
			}
			if _, err := p.DestroyKey(ctx, "acme", "gone"); err != nil {
				t.Fatalf("DestroyKey: %v", err)
			}
			for label, ct := range map[string][]byte{
				"nil":                      nil,
				"short":                    []byte("QR"),
				"garbage":                  bytes.Repeat([]byte{0xFF}, 64),
				"its own ciphertext":       good,
				"truncated own ciphertext": good[:len(good)-1],
			} {
				if _, err := p.DecryptKey(ctx, "acme", "off", ct, nil); !errors.Is(err, dek.ErrKeyDisabled) {
					t.Errorf("disabled key, %s: err = %v, want ErrKeyDisabled", label, err)
				}
				if _, err := p.DecryptKey(ctx, "acme", "gone", ct, nil); !errors.Is(err, dek.ErrKeyDestroyed) {
					t.Errorf("destroyed key, %s: err = %v, want ErrKeyDestroyed", label, err)
				}
				if _, err := p.DecryptKey(ctx, "acme", "never", ct, nil); !errors.Is(err, dek.ErrUnknownKey) {
					t.Errorf("unknown key, %s: err = %v, want ErrUnknownKey", label, err)
				}
			}
		})
	}
}

// TestDeviceResponsesShareNoTimestamps changes every timestamp a device
// response carries and proves the device's own state is untouched: disable
// and destroy stay idempotent with their first timestamps.
func TestDeviceResponsesShareNoTimestamps(t *testing.T) {
	d := dektest.New()
	ctx := context.Background()
	if _, err := d.CreateKey(ctx, "acme", "orders"); err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	disabled, err := d.DisableKey(ctx, "acme", "orders")
	if err != nil || disabled.DisabledAt == nil {
		t.Fatalf("DisableKey = %+v, %v", disabled, err)
	}
	firstDisabled := *disabled.DisabledAt
	destroyed, err := d.DestroyKey(ctx, "acme", "orders")
	if err != nil || destroyed.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", destroyed, err)
	}
	firstDestroyed := *destroyed.DestroyedAt

	var zero time.Time
	*disabled.DisabledAt, *destroyed.DisabledAt, *destroyed.DestroyedAt = zero, zero, zero
	st, err := d.KeyStatus(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("KeyStatus: %v", err)
	}
	*st.DisabledAt, *st.DestroyedAt = zero, zero
	keys, err := d.ListKeys(ctx, "acme")
	if err != nil || len(keys) != 1 {
		t.Fatalf("ListKeys = %v, %v", keys, err)
	}
	*keys[0].DisabledAt, *keys[0].DestroyedAt = zero, zero

	for label, check := range map[string]func() (*time.Time, *time.Time, error){
		"KeyStatus": func() (*time.Time, *time.Time, error) {
			st, err := d.KeyStatus(ctx, "acme", "orders")
			if err != nil {
				return nil, nil, err
			}
			return st.DisabledAt, st.DestroyedAt, nil
		},
		"ListKeys": func() (*time.Time, *time.Time, error) {
			keys, err := d.ListKeys(ctx, "acme")
			if err != nil || len(keys) != 1 {
				return nil, nil, fmt.Errorf("ListKeys = %v, %w", keys, err)
			}
			return keys[0].DisabledAt, keys[0].DestroyedAt, nil
		},
		"DisableKey again": func() (*time.Time, *time.Time, error) {
			if _, err := d.DisableKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyDestroyed) {
				return nil, nil, fmt.Errorf("DisableKey of a destroyed key err = %v, want ErrKeyDestroyed", err)
			}
			st, err := d.KeyStatus(ctx, "acme", "orders")
			if err != nil {
				return nil, nil, err
			}
			return st.DisabledAt, st.DestroyedAt, nil
		},
		"DestroyKey again": func() (*time.Time, *time.Time, error) {
			st, err := d.DestroyKey(ctx, "acme", "orders")
			if err != nil {
				return nil, nil, err
			}
			return st.DisabledAt, st.DestroyedAt, nil
		},
	} {
		dis, des, err := check()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if dis == nil || !dis.Equal(firstDisabled) || des == nil || !des.Equal(firstDestroyed) {
			t.Fatalf("%s: disabled %v, destroyed %v; want the first timestamps %v, %v", label, dis, des, firstDisabled, firstDestroyed)
		}
	}
}

// TestEmptyTenantRefusedOnBothProviders runs every default and named
// operation with an empty tenant ID against the keyring and the device: both
// refuse each with *dek.InvalidInputError naming the tenant ID, and the
// device keeps no key for the empty tenant (finding 3, review of #2799).
func TestEmptyTenantRefusedOnBothProviders(t *testing.T) {
	providers := map[string]interface {
		dek.Provider
		dek.NamedProvider
	}{
		"keyring": newSoftwareKeyring(t),
		"device":  dektest.New(),
	}
	for pname, p := range providers {
		t.Run(pname, func(t *testing.T) {
			ctx := context.Background()
			ct := []byte("ciphertext")
			calls := map[string]func() error{
				"Status":  func() error { _, err := p.Status(ctx, ""); return err },
				"Rotate":  func() error { _, err := p.Rotate(ctx, ""); return err },
				"Retire":  func() error { _, err := p.Retire(ctx, "", 1); return err },
				"Encrypt": func() error { _, err := p.Encrypt(ctx, "", []byte("x"), nil); return err },
				"Decrypt": func() error { _, err := p.Decrypt(ctx, "", ct, nil); return err },
				"Rewrap":  func() error { _, err := p.Rewrap(ctx, "", ct, nil); return err },
				"CreateKey": func() error {
					_, err := p.CreateKey(ctx, "", "orders")
					return err
				},
				"KeyStatus":  func() error { _, err := p.KeyStatus(ctx, "", "orders"); return err },
				"ListKeys":   func() error { _, err := p.ListKeys(ctx, ""); return err },
				"RotateKey":  func() error { _, err := p.RotateKey(ctx, "", "orders"); return err },
				"DisableKey": func() error { _, err := p.DisableKey(ctx, "", "orders"); return err },
				"DestroyKey": func() error { _, err := p.DestroyKey(ctx, "", "orders"); return err },
				"EncryptKey": func() error {
					_, err := p.EncryptKey(ctx, "", "orders", []byte("x"), nil)
					return err
				},
				"DecryptKey": func() error {
					_, err := p.DecryptKey(ctx, "", "orders", ct, nil)
					return err
				},
			}
			for op, call := range calls {
				err := call()
				var invalid *dek.InvalidInputError
				if !errors.As(err, &invalid) || invalid.Field != "tenant ID" {
					t.Errorf("%s with the empty tenant: err = %v, want *InvalidInputError on the tenant ID", op, err)
				}
			}
			if _, err := p.Retire(ctx, "acme", 0); !errors.Is(err, dek.ErrInvalidInput) {
				t.Errorf("Retire of version 0: err = %v, want ErrInvalidInput", err)
			}
		})
	}
}
