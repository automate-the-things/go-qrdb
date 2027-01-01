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

// Package dekprovider_test writes a tenant DEK provider the way a layer above
// does: from the names of sdk/go alone. Anything the SDK does not name fails
// to compile here.
package dekprovider_test

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// openNode opens an in-process node with no listeners over p.
func openNode(t *testing.T, p sdk.DEKProvider) *node.Node {
	t.Helper()
	cfg := sdk.DefaultDaemonConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(sdk.BackendMemory)
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: string(sdk.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Auth.Enabled = sdk.BoolPtr(false)
	n, err := node.NewStandaloneNode(context.Background(), cfg, nil, node.WithDEKProvider(p))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// must returns v, or fails the test.
func must[T any](t *testing.T) func(v T, err error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

var (
	secret = []byte("secret")
	aad    = []byte("aad")
)

func TestDEKProvider_ServesTheDefaultKeyring(t *testing.T) {
	ctx := context.Background()
	d := newDevice()
	c := openNode(t, d).Client().DEK()

	sealed := must[*transport.TenantDEKEncryptResponse](t)(c.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: secret, AAD: aad}))
	st := must[*transport.TenantDEKStatusResponse](t)(c.TenantDEKRotate(ctx, &transport.TenantDEKRequest{}))
	if st.CurrentVersion != 2 || st.Algorithm != deviceAlgorithm {
		t.Fatalf("after a rotate: version %d, algorithm %q; want 2, %q", st.CurrentVersion, st.Algorithm, deviceAlgorithm)
	}
	opened := must[*transport.TenantDEKDecryptResponse](t)(c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: sealed.Ciphertext, AAD: aad}))
	if string(opened.Plaintext) != string(secret) || opened.Version != 1 {
		t.Fatalf("decrypt = %q under version %d, want %q under 1", opened.Plaintext, opened.Version, secret)
	}
	rewrapped := must[*transport.TenantDEKRewrapResponse](t)(c.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: sealed.Ciphertext, AAD: aad}))
	if rewrapped.FromVersion != 1 || rewrapped.ToVersion != 2 {
		t.Fatalf("rewrap moved %d to %d, want 1 to 2", rewrapped.FromVersion, rewrapped.ToVersion)
	}
	if got, want := d.seen(), []string{"Encrypt", "Rotate", "Decrypt", "Rewrap"}; !slices.Equal(got, want) {
		t.Fatalf("the provider saw %v, want %v", got, want)
	}
}

func TestDEKProvider_ServesNamedKeysAndTheirRewrap(t *testing.T) {
	ctx := context.Background()
	d := newDevice()
	n := openNode(t, d)
	c := n.Client().DEK()

	must[*transport.TenantDEKKey](t)(c.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "orders"}))
	sealed := must[*transport.TenantDEKEncryptResponse](t)(c.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: "orders", Plaintext: secret, AAD: aad}))
	must[*transport.TenantDEKStatusResponse](t)(c.TenantDEKRotate(ctx, &transport.TenantDEKRequest{KeyName: "orders"}))
	st := must[*sdk.DEKStatus](t)(n.Services().DEK.RewrapKey(ctx, "", "orders", 1))
	if len(st.Versions) != 2 || st.Versions[0].KeyRef != "slot-2" || st.Versions[1].KeyRef != "slot-1" {
		t.Fatalf("after a rewrap of version 1 the versions are %+v", st.Versions)
	}
	opened := must[*transport.TenantDEKDecryptResponse](t)(c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{KeyName: "orders", Ciphertext: sealed.Ciphertext, AAD: aad}))
	if string(opened.Plaintext) != string(secret) {
		t.Fatalf("decrypt = %q, want %q", opened.Plaintext, secret)
	}
	list := must[*transport.TenantDEKListKeysResponse](t)(c.TenantDEKListKeys(ctx, &transport.TenantDEKRequest{}))
	if len(list.Keys) != 1 || list.Keys[0].Name != "orders" || list.Keys[0].CurrentVersion != 2 {
		t.Fatalf("the named keys are %+v, want orders at version 2", list.Keys)
	}
	if got, want := d.seen(), []string{"CreateKey", "EncryptKey", "RotateKey", "RewrapKey", "DecryptKey", "ListKeys"}; !slices.Equal(got, want) {
		t.Fatalf("the provider saw %v, want %v", got, want)
	}
}

func as[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

// errorNames are the errors the SDK names for a provider.
var errorNames = map[string]func(error) bool{
	"DEKInvalidInputError":         as[*sdk.DEKInvalidInputError],
	"DEKMalformedCiphertextError":  as[*sdk.DEKMalformedCiphertextError],
	"DEKAuthenticationFailedError": as[*sdk.DEKAuthenticationFailedError],
	"DEKUnknownVersionError":       as[*sdk.DEKUnknownVersionError],
	"DEKVersionRetiredError":       as[*sdk.DEKVersionRetiredError],
	"DEKRetireCurrentVersionError": as[*sdk.DEKRetireCurrentVersionError],
	"DEKConcurrentUpdateError":     as[*sdk.DEKConcurrentUpdateError],
	"DEKUnknownKeyError":           as[*sdk.DEKUnknownKeyError],
	"DEKKeyExistsError":            as[*sdk.DEKKeyExistsError],
	"DEKKeyDisabledError":          as[*sdk.DEKKeyDisabledError],
	"DEKKeyDestroyedError":         as[*sdk.DEKKeyDestroyedError],
	"DEKUnsupportedError":          as[*sdk.DEKUnsupportedError],
}

// TestDEKProvider_ErrorsReachTheCallerUnderTheirName has the provider return
// each error the SDK names, and matches what the caller gets with that name
// and no other.
func TestDEKProvider_ErrorsReachTheCallerUnderTheirName(t *testing.T) {
	ctx := context.Background()
	d := newDevice()
	n := openNode(t, d)
	c := n.Client().DEK()

	encrypt := func(name string) ([]byte, error) {
		resp, err := c.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: name, Plaintext: secret, AAD: aad})
		if err != nil {
			return nil, err
		}
		return resp.Ciphertext, nil
	}
	decrypt := func(ciphertext, aad []byte) error {
		_, err := c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: ciphertext, AAD: aad})
		return err
	}
	retire := func(version uint64) error {
		_, err := c.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: version})
		return err
	}
	create := func(name string) error {
		_, err := c.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: name})
		return err
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	// The default keyring: version 1 retired, version 2 current.
	old := must[[]byte](t)(encrypt(""))
	must[*transport.TenantDEKStatusResponse](t)(c.TenantDEKRotate(ctx, &transport.TenantDEKRequest{}))
	check(retire(1))
	current := must[[]byte](t)(encrypt(""))
	// Named keys: one live, one disabled, one destroyed.
	for _, name := range []string{"live", "disabled", "destroyed"} {
		check(create(name))
	}
	must[*transport.TenantDEKStatusResponse](t)(c.TenantDEKDisableKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "disabled"}))
	must[*transport.TenantDEKStatusResponse](t)(c.TenantDEKDestroyKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "destroyed"}))

	calls := map[string]func() error{
		"DEKInvalidInputError":         func() error { return create("not a name") },
		"DEKMalformedCiphertextError":  func() error { return decrypt([]byte("short"), aad) },
		"DEKAuthenticationFailedError": func() error { return decrypt(current, []byte("other")) },
		"DEKUnknownVersionError":       func() error { return retire(99) },
		"DEKVersionRetiredError":       func() error { return decrypt(old, aad) },
		"DEKRetireCurrentVersionError": func() error { return retire(2) },
		"DEKConcurrentUpdateError": func() error {
			d.mu.Lock()
			d.loseRewrap = true
			d.mu.Unlock()
			_, err := n.Services().DEK.RewrapKey(ctx, "", "live", 1)
			return err
		},
		"DEKUnknownKeyError":   func() error { _, err := encrypt("absent"); return err },
		"DEKKeyExistsError":    func() error { return create("live") },
		"DEKKeyDisabledError":  func() error { _, err := encrypt("disabled"); return err },
		"DEKKeyDestroyedError": func() error { _, err := encrypt("destroyed"); return err },
		"DEKUnsupportedError":  func() error { _, err := n.Services().DEK.RewrapKey(ctx, "", "", 1); return err },
	}
	for want := range errorNames {
		t.Run(want, func(t *testing.T) {
			call, ok := calls[want]
			if !ok {
				t.Fatal("no call makes the provider return this error")
			}
			before := len(d.seen())
			err := call()
			if len(d.seen()) != before+1 {
				t.Fatalf("the call did not reach the provider: %v", err)
			}
			for name, matches := range errorNames {
				if matches(err) != (name == want) {
					t.Errorf("the caller got %T (%v): matches %s = %v", err, err, name, matches(err))
				}
			}
		})
	}
}

// defaultOnly hides the device's optional halves.
type defaultOnly struct{ sdk.DEKProvider }

func TestDEKProvider_WithoutTheOptionalHalvesIsUnsupported(t *testing.T) {
	ctx := context.Background()
	d := newDevice()
	n := openNode(t, defaultOnly{d})

	_, err := n.Client().DEK().TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "orders"})
	if !as[*sdk.DEKUnsupportedError](err) {
		t.Errorf("a named-key call = %v, want *sdk.DEKUnsupportedError", err)
	}
	if _, err := n.Services().DEK.RewrapKey(ctx, "", "", 1); !as[*sdk.DEKUnsupportedError](err) {
		t.Errorf("a key rewrap = %v, want *sdk.DEKUnsupportedError", err)
	}
	if got := d.seen(); len(got) != 0 {
		t.Errorf("the provider saw %v, want nothing", got)
	}
}

// TestDEKProvider_IsWrittenFromTheSDKAlone holds this package to its purpose:
// it imports nothing of go-qrdb outside sdk/go.
func TestDEKProvider_IsWrittenFromTheSDKAlone(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source files: %v", err)
	}
	for _, file := range files {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, "github.com/jeremyhahn/go-qrdb/") && !strings.HasPrefix(path, "github.com/jeremyhahn/go-qrdb/sdk/go") {
				t.Errorf("%s imports %s", file, path)
			}
		}
	}
}
