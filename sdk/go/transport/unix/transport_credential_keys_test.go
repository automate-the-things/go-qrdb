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

package unix

import (
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credentialKeysTransport returns a transport connected to a Unix server
// whose credential service is keys.
func credentialKeysTransport(t *testing.T, keys *authtest.CredentialKeys) *Transport {
	t.Helper()
	socketPath, stop := startUnixTestServerWithCredentialServicer(t, keys)
	t.Cleanup(stop)
	tr, err := New(transport.WithAddress(socketPath), testClientTLSOption())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// wantCredentialKeyStatus fails unless got is what the credential service of
// authtest.CredentialKeys answers.
func wantCredentialKeyStatus(t *testing.T, got *transport.CredentialKeyStatusResponse) {
	t.Helper()
	want := &transport.CredentialKeyStatusResponse{}
	for _, w := range authtest.CredentialKeyWrappings() {
		want.Wrappings = append(want.Wrappings, transport.CredentialKeyWrapping(w))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("key status = %+v, want %+v", got, want)
	}
}

// TestCredentialKeys_OverTheWire: both verbs reach the server's credential
// service, the status comes back whole, and a refusal comes back as an error.
func TestCredentialKeys_OverTheWire(t *testing.T) {
	keys := &authtest.CredentialKeys{}
	tr := credentialKeysTransport(t, keys)
	if err := tr.RewrapCredentialKey(context.Background()); err != nil {
		t.Fatalf("rewrap: %v", err)
	}
	st, err := tr.CredentialKeyStatus(context.Background())
	if err != nil {
		t.Fatalf("key status: %v", err)
	}
	wantCredentialKeyStatus(t, st)
	if n := keys.Calls(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}

	refused := credentialKeysTransport(t, &authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable})
	if err := refused.RewrapCredentialKey(context.Background()); err == nil {
		t.Fatal("rewrap hid the service's refusal")
	}
	if st, err := refused.CredentialKeyStatus(context.Background()); err == nil || st != nil {
		t.Fatalf("key status = %+v, %v; want the service's refusal", st, err)
	}
}
