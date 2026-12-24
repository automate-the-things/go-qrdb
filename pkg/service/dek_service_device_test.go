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

package service

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/dek/dektest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func newDeviceDEKService(t *testing.T) (*DEKService, *dektest.Device) {
	t.Helper()
	device := dektest.New()
	svc, err := NewDEKService(device)
	if err != nil {
		t.Fatal(err)
	}
	return svc, device
}

// TestDEKServiceOverADevice runs the whole DEK lifecycle against a device that
// never exports a key: every operation is served by the device and the caller
// only ever holds opaque ciphertext handles.
func TestDEKServiceOverADevice(t *testing.T) {
	svc, device := newDeviceDEKService(t)
	ctx := asTenant("acme")

	sealed, err := svc.Encrypt(ctx, "", "", []byte("v"), []byte("aad"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if !bytes.HasPrefix(sealed.Ciphertext, []byte("device-handle:")) {
		t.Fatalf("ciphertext %q is not a device handle", sealed.Ciphertext)
	}
	opened, err := svc.Decrypt(ctx, "", "", sealed.Ciphertext, []byte("aad"))
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("v")) {
		t.Fatalf("Decrypt = %+v, %v", opened, err)
	}
	if _, err := svc.Rotate(ctx, "", ""); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	rw, err := svc.Rewrap(ctx, "", sealed.Ciphertext, []byte("aad"))
	if err != nil || rw.FromVersion != 1 || rw.ToVersion != 2 {
		t.Fatalf("Rewrap = %+v, %v", rw, err)
	}
	if _, err := svc.Retire(ctx, "", 2); !errors.Is(err, dek.ErrRetireCurrentVersion) {
		t.Fatalf("retire current: err = %v", err)
	}
	st, err := svc.Retire(ctx, "", 1)
	if err != nil || st.Versions[0].RetiredAt == nil {
		t.Fatalf("Retire = %+v, %v", st, err)
	}
	if _, err := svc.Decrypt(ctx, "", "", sealed.Ciphertext, []byte("aad")); err == nil {
		t.Fatal("a retired version's ciphertext still opens")
	}

	want := []string{"encrypt:acme", "decrypt:acme", "rotate:acme", "rewrap:acme", "retire:acme", "retire:acme", "decrypt:acme"}
	got := device.Ops()
	if len(got) != len(want) {
		t.Fatalf("device ops = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("device ops = %v, want %v", got, want)
		}
	}
}

// TestDEKServiceOverADeviceKeepsTenantIsolation: the service's tenant binding is
// enforced above the provider, so a device cannot be asked to cross tenants.
func TestDEKServiceOverADeviceKeepsTenantIsolation(t *testing.T) {
	svc, device := newDeviceDEKService(t)
	if _, err := svc.Encrypt(asTenant("acme"), "", "", []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	before := len(device.Ops())
	for _, caller := range []string{"globex", tenantid.System} {
		_, err := svc.Status(asTenant(caller), "acme", "")
		var ct *dek.CrossTenantError
		if !errors.As(err, &ct) {
			t.Fatalf("%s: err = %v, want *dek.CrossTenantError", caller, err)
		}
	}
	if after := len(device.Ops()); after != before {
		t.Fatalf("a refused cross-tenant call reached the device (%d ops, was %d)", after, before)
	}
}

func TestDEKService_NamedKeysReachTheDevice(t *testing.T) {
	svc, device := newDeviceDEKService(t)
	st, err := svc.CreateKey(asTenant("acme"), "", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if st.KeyName != "payments" || st.TenantID != "acme" || st.Current != 1 {
		t.Fatalf("CreateKey status = %+v, want acme/payments at version 1", st)
	}
	keys, err := svc.ListKeys(asTenant("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].Name != "payments" || keys[0].TenantID != "acme" {
		t.Fatalf("ListKeys = %+v, want acme/payments", keys)
	}
	// A key name routes status, rotate, encrypt and decrypt to the device's
	// named-key methods; the empty name to its default-keyring methods.
	sealed, err := svc.Encrypt(asTenant("acme"), "", "payments", []byte("v"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Decrypt(asTenant("acme"), "", "payments", sealed.Ciphertext, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Rotate(asTenant("acme"), "", "payments"); err != nil {
		t.Fatal(err)
	}
	if st, err := svc.Status(asTenant("acme"), "", "payments"); err != nil || st.KeyName != "payments" || st.Current != 2 {
		t.Fatalf("Status(payments) = %+v, %v; want payments at version 2", st, err)
	}
	if st, err := svc.Status(asTenant("acme"), "", ""); err != nil || st.KeyName != "" {
		t.Fatalf("default Status = %+v, %v; want the default keyring", st, err)
	}
	if st, err := svc.DisableKey(asTenant("acme"), "", "payments"); err != nil || st.DisabledAt == nil {
		t.Fatalf("DisableKey(payments) = %+v, %v; want a disabled key", st, err)
	}
	if st, err := svc.DestroyKey(asTenant("acme"), "", "payments"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey(payments) = %+v, %v; want a destroyed key", st, err)
	}
	ops := device.Ops()
	want := []string{"create-key:acme", "list-keys:acme", "encrypt-key:acme", "decrypt-key:acme", "rotate-key:acme", "key-status:acme", "status:acme", "disable-key:acme", "destroy-key:acme"}
	if strings.Join(ops, " ") != strings.Join(want, " ") {
		t.Fatalf("device ops = %v, want %v", ops, want)
	}

	// A refused cross-tenant call never reaches the device.
	for _, caller := range []string{"globex", tenantid.System} {
		var ct *dek.CrossTenantError
		if _, err := svc.CreateKey(asTenant(caller), "acme", "other"); !errors.As(err, &ct) {
			t.Fatalf("%s CreateKey: err = %v, want *dek.CrossTenantError", caller, err)
		}
		if _, err := svc.ListKeys(asTenant(caller), "acme"); !errors.As(err, &ct) {
			t.Fatalf("%s ListKeys: err = %v, want *dek.CrossTenantError", caller, err)
		}
		if _, err := svc.DisableKey(asTenant(caller), "acme", "payments"); !errors.As(err, &ct) {
			t.Fatalf("%s DisableKey: err = %v, want *dek.CrossTenantError", caller, err)
		}
		if _, err := svc.DestroyKey(asTenant(caller), "acme", "payments"); !errors.As(err, &ct) {
			t.Fatalf("%s DestroyKey: err = %v, want *dek.CrossTenantError", caller, err)
		}
	}
	if after := len(device.Ops()); after != len(ops) {
		t.Fatalf("a refused cross-tenant call reached the device (%d ops, was %d)", after, len(ops))
	}
}
