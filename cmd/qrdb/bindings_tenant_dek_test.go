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

//go:build !integration

// bindings_tenant_dek_test.go drives the desktop TenantBinding DEK methods
// through the embedded transport over the production keyring service.
package main

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// TestTenantBinding_DEKRoundTrip drives the desktop DEK bindings over a real
// keyring: an empty keyring, rotate, rewrap an old ciphertext, retire the old
// version and refuse retiring the current one.
func TestTenantBinding_DEKRoundTrip(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), newMockAdminService(),
		embedded.WithDEKService(newDEKCLIService(t)))
	b := NewTenantBinding(testLogger(t), conn)

	st, err := b.DEKStatus("")
	if err != nil {
		t.Fatalf("DEKStatus: %v", err)
	}
	if st.CurrentVersion != 0 || len(st.Versions) != 0 {
		t.Fatalf("new keyring: want no versions, got current %d, %d versions", st.CurrentVersion, len(st.Versions))
	}

	if st, err = b.DEKRotate(""); err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	if st.CurrentVersion != 1 {
		t.Fatalf("after first rotate: current %d, want 1", st.CurrentVersion)
	}

	cl, err := conn.loadClient()
	if err != nil {
		t.Fatal(err)
	}
	aad := []byte("acme/db/password/v3")
	enc, err := cl.DEK().TenantDEKEncrypt(context.Background(), &transport.TenantDEKEncryptRequest{
		Plaintext: []byte("s3cret"),
		AAD:       aad,
	})
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	if st, err = b.DEKRotate(""); err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	if st.CurrentVersion != 2 || len(st.Versions) != 2 {
		t.Fatalf("after second rotate: current %d, %d versions", st.CurrentVersion, len(st.Versions))
	}

	rw, err := b.DEKRewrap("", base64.StdEncoding.EncodeToString(enc.Ciphertext), base64.StdEncoding.EncodeToString(aad))
	if err != nil {
		t.Fatalf("DEKRewrap: %v", err)
	}
	if rw.FromVersion != 1 || rw.ToVersion != 2 {
		t.Fatalf("rewrap: from %d to %d, want 1 to 2", rw.FromVersion, rw.ToVersion)
	}

	if st, err = b.DEKRetire("", 1); err != nil {
		t.Fatalf("DEKRetire: %v", err)
	}
	if st.Versions[0].RetiredAt == nil {
		t.Fatal("version 1 not retired")
	}
	if _, err := b.DEKRetire("", 2); err == nil {
		t.Fatal("retiring the current version must be refused")
	}
	if _, err := b.DEKStatus("someone-else"); err == nil {
		t.Fatal("another tenant must be refused")
	}
}

// TestTenantBinding_DEKRewrapBadBase64 refuses a non-base64 value before
// any call and names the field.
func TestTenantBinding_DEKRewrapBadBase64(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	for _, tc := range []struct{ field, ct, aad string }{
		{"ciphertext", "%%%", ""},
		{"aad", "QQ==", "%%%"},
	} {
		_, err := b.DEKRewrap("", tc.ct, tc.aad)
		var de *Base64DecodeError
		if !errors.As(err, &de) || de.Field != tc.field {
			t.Fatalf("%s: want *Base64DecodeError on %s, got %T: %v", tc.field, tc.field, err, err)
		}
	}
}

// TestTenantBinding_DEKNotConnected refuses every DEK call with no client.
func TestTenantBinding_DEKNotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	_, err := b.DEKStatus("")
	assertNotConnected(t, err)
	_, err = b.DEKRotate("")
	assertNotConnected(t, err)
	_, err = b.DEKRetire("", 1)
	assertNotConnected(t, err)
	_, err = b.DEKRewrap("", "QQ==", "")
	assertNotConnected(t, err)
}
