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

package sdk_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// assertRefused checks that Resolve gave no store and a refusal that does not
// match ErrTenantStoreSealed.
func assertRefused(t *testing.T, store kvstore.KVStore, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("Resolve returned no error")
	}
	if store != nil {
		t.Errorf("Resolve returned the store %T beside the error %v", store, err)
	}
	if errors.Is(err, sdk.ErrTenantStoreSealed) {
		t.Errorf("err = %v matches ErrTenantStoreSealed", err)
	}
}

// assertMismatch checks that err names both tenants.
func assertMismatch(t *testing.T, err error, tenantID, certTenantID string) *sdk.TenantCredentialMismatchError {
	t.Helper()
	mismatch, ok := errors.AsType[*sdk.TenantCredentialMismatchError](err)
	if !ok {
		t.Fatalf("err = %T %v, want *TenantCredentialMismatchError", err, err)
	}
	if mismatch.TenantID != tenantID || mismatch.CertificateTenantID != certTenantID {
		t.Errorf("the error names %q and %q, want %q and %q", mismatch.TenantID, mismatch.CertificateTenantID, tenantID, certTenantID)
	}
	return mismatch
}

// TestRemoteTenantStore_OneConnectionPerTenant writes one key in two tenants
// with the certificate each tenant issued. Each tenant is dialed once and reads
// its own value. On the Unix socket both clients are the same process, so the
// tenant can only have come from the certificate.
func TestRemoteTenantStore_OneConnectionPerTenant(t *testing.T) {
	c := newRemoteCluster(t)
	acme, vault := c.newTenant(t, "acme"), c.newTenant(t, "vault")
	certs := map[string]*tls.Certificate{
		"acme":  c.newPrincipal(t, acme, "program", programPerms...),
		"vault": c.newPrincipal(t, vault, "program", programPerms...),
	}
	// The same principal without the resolver, in the tenant's default database.
	unconfined := c.login(t, certs["acme"])
	eachRemote(t, func(t *testing.T, k remoteKind) {
		p := newPath(t, k.network, k.addr(c.n))
		r := newRemoteResolver(t, k, p.addr, c.ca.Pool, certs)
		key := "shared/" + k.name
		for _, id := range []string{"acme", "vault"} {
			if err := r.mustResolve(t, id).Put(remoteContext(t), key, []byte(id)); err != nil {
				t.Fatalf("Put in %s: %v", id, err)
			}
		}
		for _, id := range []string{"acme", "vault"} {
			got, err := r.mustResolve(t, id).Get(remoteContext(t), key)
			if err != nil || string(got) != id {
				t.Errorf("Get in %s = %q, %v, want %q", id, got, err, id)
			}
		}
		if got, want := r.dials.counts(), map[string]int{"acme": 1, "vault": 1}; !maps.Equal(got, want) {
			t.Errorf("dials = %v, want %v", got, want)
		}
		// REST and MCP keep a pool of connections for a client, and QUIC has none
		// to accept.
		if k.name == "grpc" || k.name == "unix" {
			if got := p.accepted.Load(); got != 2 {
				t.Errorf("the node was connected to %d times, want once for each tenant", got)
			}
		}
		// The records are in the named database and not in the tenant's default.
		if _, err := unconfined.KV().Get(remoteContext(t), key); !isKeyNotFound(err) {
			t.Errorf("Get in the default database: err = %v, want a key that is not found", err)
		}
	})
}

// assertNoCredential checks that Resolve refused acme because its source has no
// credential for it.
func assertNoCredential(t *testing.T, store kvstore.KVStore, err error) {
	t.Helper()
	assertRefused(t, store, err)
	if missing, ok := errors.AsType[*sdk.TenantCredentialNotFoundError](err); !ok || missing.TenantID != "acme" {
		t.Errorf("err = %T %v, want *TenantCredentialNotFoundError of acme", err, err)
	}
}

// duringScan runs fn while a scan of store is in progress.
func duringScan(t *testing.T, store kvstore.KVStore, fn func()) {
	t.Helper()
	ran := false
	err := store.Scan(remoteContext(t), "", func(string, []byte) error {
		if !ran {
			ran = true
			fn()
		}
		return nil
	})
	if err != nil || !ran {
		t.Fatalf("Scan: err = %v, a record was seen: %v", err, ran)
	}
}

// assertConnections checks how often acme was dialed and how many of its
// transports were closed.
func (r *remoteResolver) assertConnections(t *testing.T, when string, dialed, closed int) {
	t.Helper()
	if got := r.dials.counts()["acme"]; got != dialed {
		t.Errorf("%s: acme was dialed %d times, want %d", when, got, dialed)
	}
	if got := r.dials.closes("acme"); got != closed {
		t.Errorf("%s: %d connections of acme were closed, want %d", when, got, closed)
	}
}

// TestRemoteTenantStore_RenewedCertificateOpensANewConnection gives the program
// another certificate while a call is in progress. The next Resolve opens a
// connection with it, and the first one closes when the call has ended. The
// first certificate may write and the second may not, so each call shows which
// one it was made with.
func TestRemoteTenantStore_RenewedCertificateOpensANewConnection(t *testing.T) {
	c := newRemoteCluster(t)
	acme := c.newTenant(t, "acme")
	first := c.newPrincipal(t, acme, "program", append(slices.Clone(programPerms), permission.KVRange)...)
	second := c.newPrincipal(t, acme, "reader", permission.DatabasesRead, permission.KVGet)
	eachRemote(t, func(t *testing.T, k remoteKind) {
		p := newPath(t, k.network, k.addr(c.n))
		r := newRemoteResolver(t, k, p.addr, c.ca.Pool, map[string]*tls.Certificate{"acme": first})
		for range 2 {
			if err := r.mustResolve(t, "acme").Put(remoteContext(t), k.name, []byte("v")); err != nil {
				t.Fatalf("Put with the first certificate: %v", err)
			}
		}
		r.assertConnections(t, "one certificate", 1, 0)
		// The same certificate in another value is no other certificate.
		again := *first
		r.creds.set("acme", &again)
		kept := r.mustResolve(t, "acme")
		r.assertConnections(t, "the same certificate again", 1, 0)

		r.creds.set("acme", second)
		r.assertConnections(t, "before the next Resolve", 1, 0)
		duringScan(t, kept, func() {
			renewed := r.mustResolve(t, "acme")
			for name, store := range map[string]kvstore.KVStore{"renewed": renewed, "resolved before": kept} {
				if got, err := store.Get(remoteContext(t), k.name); err != nil || string(got) != "v" {
					t.Errorf("Get, %s: %q, %v, want v", name, got, err)
				}
				if err := store.Put(remoteContext(t), k.name, []byte("w")); err == nil || errors.Is(err, sdk.ErrTenantStoreSealed) {
					t.Errorf("Put, %s: err = %v, want the server's refusal of the second certificate", name, err)
				}
			}
			r.assertConnections(t, "a call in progress on the first connection", 2, 0)
			p.assertOpen(t, k, 2)
		})
		r.assertConnections(t, "no call on the first connection", 2, 1)
		p.assertOpen(t, k, 1)
		if got, err := r.mustResolve(t, "acme").Get(remoteContext(t), k.name); err != nil || string(got) != "v" {
			t.Errorf("Get after the first connection closed: %q, %v, want v", got, err)
		}
		r.assertConnections(t, "the second certificate in use", 2, 1)
	})
}

// TestRemoteTenantStore_WithdrawnCredentialClosesTheConnection takes the
// tenant's credential away while a call is in progress. The next Resolve is
// refused, the connection closes when the call has ended, and the store that
// was resolved sends nothing any more.
func TestRemoteTenantStore_WithdrawnCredentialClosesTheConnection(t *testing.T) {
	c := newRemoteCluster(t)
	cert := c.newPrincipal(t, c.newTenant(t, "acme"), "program", append(slices.Clone(programPerms), permission.KVRange)...)
	eachRemote(t, func(t *testing.T, k remoteKind) {
		p := newPath(t, k.network, k.addr(c.n))
		r := newRemoteResolver(t, k, p.addr, c.ca.Pool, map[string]*tls.Certificate{"acme": cert})
		store := r.mustResolve(t, "acme")
		if err := store.Put(remoteContext(t), k.name, []byte("v")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		r.creds.set("acme", nil)
		duringScan(t, store, func() {
			got, err := r.Resolve(remoteContext(t), "acme")
			assertNoCredential(t, got, err)
			r.assertConnections(t, "a call in progress", 1, 0)
			assertUnreachable(t, "Put during the call", store.Put(remoteContext(t), k.name, []byte("w")), "acme")
		})
		r.assertConnections(t, "no call in progress", 1, 1)
		p.assertOpen(t, k, 0)
		for name, err := range eachCall(remoteContext(t), store, k.name) {
			assertUnreachable(t, name, err, "acme")
		}
		r.assertConnections(t, "calls without a credential", 1, 1)

		r.creds.set("acme", cert)
		if got, err := r.mustResolve(t, "acme").Get(remoteContext(t), k.name); err != nil || string(got) != "v" {
			t.Errorf("Get with the credential back: %q, %v, want v", got, err)
		}
		r.assertConnections(t, "the credential back", 2, 1)
	})
}

// TestRemoteTenantStore_CloseEndsEveryConnection closes a resolver with the
// connections of two tenants, once with no call in progress and once while the
// answer to a write is outstanding. The write was applied, so its error must
// not say that nothing was written.
func TestRemoteTenantStore_CloseEndsEveryConnection(t *testing.T) {
	c := newRemoteCluster(t)
	certs := map[string]*tls.Certificate{}
	for _, id := range []string{"acme", "vault"} {
		certs[id] = c.newPrincipal(t, c.newTenant(t, id), "program", programPerms...)
	}
	eachRemote(t, func(t *testing.T, k remoteKind) {
		direct := c.resolver(t, k, certs).mustResolve(t, "acme")
		p := newPath(t, k.network, k.addr(c.n))
		unused := newRemoteResolver(t, k, p.addr, c.ca.Pool, certs)
		unused.mustResolve(t, "acme")
		unused.mustResolve(t, "vault")
		p.assertOpen(t, k, 2)
		if err := unused.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		for _, id := range []string{"acme", "vault"} {
			if got := unused.dials.closes(id); got != 1 {
				t.Errorf("no call in progress: %d connections of %s were closed, want 1", got, id)
			}
		}
		p.assertOpen(t, k, 0)

		r := newRemoteResolver(t, k, p.addr, c.ca.Pool, certs)
		acme, vault := r.mustResolve(t, "acme"), r.mustResolve(t, "vault")
		p.hold()
		ctx := remoteContext(t)
		written := make(chan error, 1)
		go func() { written <- acme.Put(ctx, k.name, []byte("v")) }()
		for {
			if got, err := direct.Get(ctx, k.name); err != nil {
				t.Fatalf("Get: %v", err)
			} else if string(got) == "v" {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := r.Close(); err != nil {
			t.Logf("Close: %v", err)
		}
		err := <-written
		if _, ok := errors.AsType[*sdk.ClientClosedError](err); !ok || errors.Is(err, context.Canceled) || errors.Is(err, sdk.ErrTenantStoreSealed) {
			t.Errorf("the write in progress: err = %T %v, want *ClientClosedError alone", err, err)
		}
		for _, id := range []string{"acme", "vault"} {
			if got := r.dials.closes(id); got != 1 {
				t.Errorf("%d connections of %s were closed, want 1", got, id)
			}
		}
		for name, err := range eachCall(remoteContext(t), vault, k.name) {
			assertUnreachable(t, name, err, "vault")
		}
		store, err := r.Resolve(remoteContext(t), "vault")
		assertRefused(t, store, err)
		if _, ok := errors.AsType[*sdk.ClientClosedError](err); !ok {
			t.Errorf("Resolve: err = %T %v, want *ClientClosedError", err, err)
		}
		if got, want := r.dials.counts(), map[string]int{"acme": 1, "vault": 1}; !maps.Equal(got, want) {
			t.Errorf("dials = %v, want %v", got, want)
		}
	})
}

func isKeyNotFound(err error) bool {
	_, ok := errors.AsType[*transport.KeyNotFoundError](err)
	return ok
}

// TestRemoteTenantStore_NoCredentialNamesTheTenant resolves a tenant the
// source has nothing for. Nothing is dialed.
func TestRemoteTenantStore_NoCredentialNamesTheTenant(t *testing.T) {
	eachRemote(t, func(t *testing.T, k remoteKind) {
		r := newRemoteResolver(t, k, "127.0.0.1:1", x509.NewCertPool(), nil)
		store, err := r.Resolve(remoteContext(t), "acme")
		assertRefused(t, store, err)
		missing, ok := errors.AsType[*sdk.TenantCredentialNotFoundError](err)
		if !ok || missing.TenantID != "acme" {
			t.Errorf("err = %T %v, want *TenantCredentialNotFoundError of acme", err, err)
		}
		if got := r.dials.counts(); len(got) != 0 {
			t.Errorf("dials = %v, want none", got)
		}
	})
}

// TestRemoteTenantStore_CredentialOfAnotherTenantRefusedBeforeDial files
// credentials under a tenant they do not belong to.
func TestRemoteTenantStore_CredentialOfAnotherTenantRefusedBeforeDial(t *testing.T) {
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	vaults := issue(t, ca, "program", "vault")
	// The parsed copy says acme; the bytes that would be presented say vault.
	parsedAsAcme := *vaults
	if parsedAsAcme.Leaf, err = x509.ParseCertificate(issue(t, ca, "program", "acme").Certificate[0]); err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, tc := range []struct {
		name        string
		cert        *tls.Certificate
		certsTenant string
	}{
		{"another tenant", vaults, "vault"},
		{"another tenant beside a parsed copy of acme", &parsedAsAcme, "vault"},
		{"the system tenant", issue(t, ca, "program", sdk.SystemTenantID), sdk.SystemTenantID},
		{"no tenant", issue(t, ca, "program", ""), ""},
		{"no certificate", &tls.Certificate{}, ""},
		{"not a certificate", &tls.Certificate{Certificate: [][]byte{[]byte("no DER")}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachRemote(t, func(t *testing.T, k remoteKind) {
				r := newRemoteResolver(t, k, "127.0.0.1:1", ca.Pool, map[string]*tls.Certificate{"acme": tc.cert})
				store, err := r.Resolve(remoteContext(t), "acme")
				assertRefused(t, store, err)
				mismatch := assertMismatch(t, err, "acme", tc.certsTenant)
				if tc.certsTenant == "" && mismatch.Err == nil {
					t.Errorf("%v does not say why the certificate names no tenant", err)
				}
				if got := r.dials.counts(); len(got) != 0 {
					t.Errorf("dials = %v, want none", got)
				}
			})
		})
	}
}

// delegationCert returns a certificate of tenantID that carries ext. Only its
// signer differs from an issued one, which the resolver does not check: the
// server does.
func delegationCert(t *testing.T, ca *qrdbdharness.CA, tenantID string, ext pkix.Extension) *tls.Certificate {
	t.Helper()
	pair := issue(t, ca, "program", tenantID)
	template, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	template.ExtraExtensions = []pkix.Extension{ext}
	der, err := x509.CreateCertificate(rand.Reader, template, template, template.PublicKey, pair.PrivateKey)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: pair.PrivateKey}
}

// TestRemoteTenantStore_DelegationCertificateRefused files a delegation
// certificate of the tenant itself. One that cannot be read is refused too.
func TestRemoteTenantStore_DelegationCertificateRefused(t *testing.T) {
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	ext, err := sdk.DelegationGrant{Tenant: "acme", Principal: "program", Scope: []string{"kv:get"}}.Extension()
	if err != nil {
		t.Fatalf("Extension: %v", err)
	}
	unreadable := ext
	unreadable.Value = []byte("no grant")
	for name, ext := range map[string]pkix.Extension{"delegation": ext, "unreadable delegation": unreadable} {
		cert := delegationCert(t, ca, "acme", ext)
		t.Run(name, func(t *testing.T) {
			eachRemote(t, func(t *testing.T, k remoteKind) {
				r := newRemoteResolver(t, k, "127.0.0.1:1", ca.Pool, map[string]*tls.Certificate{"acme": cert})
				store, err := r.Resolve(remoteContext(t), "acme")
				assertRefused(t, store, err)
				if mismatch := assertMismatch(t, err, "acme", "acme"); mismatch.Err == nil {
					t.Errorf("%v does not say that the certificate is a delegation", err)
				}
				if got := r.dials.counts(); len(got) != 0 {
					t.Errorf("dials = %v, want none", got)
				}
			})
		})
	}
}

// TestRemoteTenantStore_GuardedWrites runs each guarded write once with its
// guard held and once without.
func TestRemoteTenantStore_GuardedWrites(t *testing.T) {
	c := newRemoteCluster(t)
	certs := map[string]*tls.Certificate{"acme": c.newPrincipal(t, c.newTenant(t, "acme"), "program", programPerms...)}
	eachRemote(t, func(t *testing.T, k remoteKind) {
		ctx := remoteContext(t)
		store := c.resolver(t, k, certs).mustResolve(t, "acme")
		atomicStore, ok := store.(kvstore.AtomicKVStore)
		if !ok {
			t.Fatalf("%T is no kvstore.AtomicKVStore", store)
		}
		batch, ok := store.(kvstore.MultiGuardedBatchKVStore)
		if !ok {
			t.Fatalf("%T is no kvstore.MultiGuardedBatchKVStore", store)
		}
		if reporter, ok := store.(kvstore.GuardedBatchReporter); !ok || !reporter.HasGuardedBatch() {
			t.Fatalf("%T does not report the guarded batch", store)
		}
		a, b := k.name+"/a", k.name+"/b"
		write := []kvstore.KV{{Key: b, Value: []byte("batch")}}
		for _, step := range []struct {
			name string
			run  func() (bool, error)
			want bool
			a, b string
		}{
			{"put if absent, absent", func() (bool, error) { return atomicStore.PutIfAbsent(ctx, a, []byte("1")) }, true, "1", ""},
			{"put if absent, present", func() (bool, error) { return atomicStore.PutIfAbsent(ctx, a, []byte("x")) }, false, "1", ""},
			{"swap, other value", func() (bool, error) { return atomicStore.CompareAndSwap(ctx, a, []byte("x"), []byte("y")) }, false, "1", ""},
			{"swap, same value", func() (bool, error) { return atomicStore.CompareAndSwap(ctx, a, []byte("1"), []byte("2")) }, true, "2", ""},
			{"batch, one guard fails", func() (bool, error) {
				return batch.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: a, Value: []byte("2")}, {Key: b, Value: []byte("x")}}, write)
			}, false, "2", ""},
			{"batch, guards hold", func() (bool, error) {
				return batch.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: a, Value: []byte("2")}, {Key: b}}, write)
			}, true, "2", "batch"},
			{"batch of one guard, fails", func() (bool, error) {
				return batch.PutAllIfUnchanged(ctx, a, []byte("1"), []kvstore.KV{{Key: b, Delete: true}})
			}, false, "2", "batch"},
			{"batch of one guard, holds", func() (bool, error) {
				return batch.PutAllIfUnchanged(ctx, a, []byte("2"), []kvstore.KV{{Key: b, Delete: true}})
			}, true, "2", ""},
			{"delete, other value", func() (bool, error) { return atomicStore.CompareAndDelete(ctx, a, []byte("1")) }, false, "2", ""},
			{"delete, same value", func() (bool, error) { return atomicStore.CompareAndDelete(ctx, a, []byte("2")) }, true, "", ""},
		} {
			if got, err := step.run(); err != nil || got != step.want {
				t.Fatalf("%s: applied = %v, %v, want %v", step.name, got, err, step.want)
			}
			for key, want := range map[string]string{a: step.a, b: step.b} {
				if got, err := store.Get(ctx, key); err != nil || string(got) != want {
					t.Fatalf("%s: %s = %q, %v, want %q", step.name, key, got, err, want)
				}
			}
		}
	})
}

// TestRemoteTenantStore_SealedAndUnreachableMatch seals one tenant and then
// ends the node. A refusal of the sealed tenant, and then every call to a node
// that is gone, matches ErrTenantStoreSealed, on a connection that was open and
// on a new one. The tenant that is not sealed is served between the two.
func TestRemoteTenantStore_SealedAndUnreachableMatch(t *testing.T) {
	c := newRemoteCluster(t)
	acme, vault := c.newTenant(t, "acme"), c.newTenant(t, "vault")
	certs := map[string]*tls.Certificate{
		"acme":  c.newPrincipal(t, acme, "program", programPerms...),
		"vault": c.newPrincipal(t, vault, "program", programPerms...),
	}
	open, fresh := map[string]*remoteResolver{}, map[string]*remoteResolver{}
	addrs := map[string]string{}
	for _, k := range remoteKinds {
		open[k.name], fresh[k.name] = c.resolver(t, k, certs), c.resolver(t, k, certs)
		addrs[k.name] = k.addr(c.n)
		for _, id := range []string{"acme", "vault"} {
			if err := open[k.name].mustResolve(t, id).Put(remoteContext(t), k.name, []byte("v")); err != nil {
				t.Fatalf("%s: Put in %s: %v", k.name, id, err)
			}
		}
	}

	vault.seal(t)
	for _, k := range remoteKinds {
		t.Run("sealed/"+k.name, func(t *testing.T) {
			store := open[k.name].mustResolve(t, "vault")
			for name, err := range eachCall(remoteContext(t), store, k.name) {
				if !errors.Is(err, sdk.ErrTenantStoreSealed) || !transport.IsTenantSealed(err) {
					t.Errorf("%s: err = %T %v, want ErrTenantStoreSealed with the server's reason", name, err, err)
				}
				if _, ok := errors.AsType[*sdk.TenantStoreUnreachableError](err); ok {
					t.Errorf("%s: %v says that a sealed tenant is unreachable", name, err)
				}
			}
			got, err := fresh[k.name].Resolve(remoteContext(t), "vault")
			if got != nil || !errors.Is(err, sdk.ErrTenantStoreSealed) || !transport.IsTenantSealed(err) {
				t.Errorf("Resolve = %v, %T %v, want ErrTenantStoreSealed with the server's reason", got, err, err)
			}
			if value, err := open[k.name].mustResolve(t, "acme").Get(remoteContext(t), k.name); err != nil || string(value) != "v" {
				t.Errorf("Get in the tenant that is not sealed = %q, %v", value, err)
			}
		})
	}

	stores := map[string]kvstore.KVStore{}
	for _, k := range remoteKinds {
		stores[k.name] = open[k.name].mustResolve(t, "acme")
	}
	if err := c.n.Close(); err != nil {
		t.Fatalf("close the node: %v", err)
	}
	for _, k := range remoteKinds {
		t.Run("unreachable/"+k.name, func(t *testing.T) {
			store := stores[k.name]
			// The first calls can still meet the connection that is ending.
			deadline := time.Now().Add(20 * time.Second)
			for {
				_, err := store.Get(remoteContext(t), k.name)
				if errors.Is(err, sdk.ErrTenantStoreSealed) || time.Now().After(deadline) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			for name, err := range eachCall(remoteContext(t), store, k.name) {
				assertUnreachable(t, name, err, "acme")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			got, err := newRemoteResolver(t, k, addrs[k.name], c.ca.Pool, certs).Resolve(ctx, "acme")
			if got != nil {
				t.Errorf("Resolve returned the store %T", got)
			}
			assertUnreachable(t, "Resolve", err, "acme")
			_, err = open[k.name].Resolve(ctx, "acme")
			assertUnreachable(t, "Resolve on the open connection", err, "acme")
		})
	}
}

// eachCall runs each kind of operation of store on key and returns the errors.
func eachCall(ctx context.Context, store kvstore.KVStore, key string) map[string]error {
	guarded := store.(kvstore.MultiGuardedBatchKVStore)
	swaps := store.(kvstore.AtomicKVStore)
	calls := map[string]func() error{
		"Get":    func() error { _, err := store.Get(ctx, key); return err },
		"Exists": func() error { _, err := store.Exists(ctx, key); return err },
		"List":   func() error { _, err := store.List(ctx, key); return err },
		"Scan": func() error {
			return store.Scan(ctx, key, func(string, []byte) error { return nil })
		},
		"Put":              func() error { return store.Put(ctx, key, []byte("x")) },
		"Delete":           func() error { return store.Delete(ctx, key) },
		"PutIfAbsent":      func() error { _, err := swaps.PutIfAbsent(ctx, key, nil); return err },
		"CompareAndSwap":   func() error { _, err := swaps.CompareAndSwap(ctx, key, []byte("v"), []byte("x")); return err },
		"CompareAndDelete": func() error { _, err := swaps.CompareAndDelete(ctx, key, []byte("v")); return err },
		"PutAllIfAllUnchanged": func() error {
			_, err := guarded.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: key, Value: []byte("v")}}, []kvstore.KV{{Key: key, Delete: true}})
			return err
		},
	}
	errs := make(map[string]error, len(calls))
	for name, call := range calls {
		errs[name] = call()
	}
	return errs
}

// assertUnreachable checks that err names the tenant, matches
// ErrTenantStoreSealed and keeps a cause.
func assertUnreachable(t *testing.T, name string, err error, tenantID string) {
	t.Helper()
	unreachable, ok := errors.AsType[*sdk.TenantStoreUnreachableError](err)
	if !ok {
		t.Errorf("%s: err = %T %v, want *TenantStoreUnreachableError", name, err, err)
		return
	}
	if !errors.Is(err, sdk.ErrTenantStoreSealed) || unreachable.TenantID != tenantID || unreachable.Err == nil {
		t.Errorf("%s: %+v, want tenant %s, a cause and a match of ErrTenantStoreSealed", name, unreachable, tenantID)
	}
}

// TestRemoteTenantStore_LostWriteAnswerIsNotSealed discards the answers of the
// node, waits until a write has been applied and then ends the path. The write
// is there, so its error must not say that nothing was written.
func TestRemoteTenantStore_LostWriteAnswerIsNotSealed(t *testing.T) {
	c := newRemoteCluster(t)
	certs := map[string]*tls.Certificate{"acme": c.newPrincipal(t, c.newTenant(t, "acme"), "program", programPerms...)}
	writes := map[string]func(ctx context.Context, store kvstore.KVStore, key string) error{
		"put": func(ctx context.Context, store kvstore.KVStore, key string) error {
			return store.Put(ctx, key, []byte("v"))
		},
		"put if absent": func(ctx context.Context, store kvstore.KVStore, key string) error {
			_, err := store.(kvstore.AtomicKVStore).PutIfAbsent(ctx, key, []byte("v"))
			return err
		},
		"batch": func(ctx context.Context, store kvstore.KVStore, key string) error {
			_, err := store.(kvstore.MultiGuardedBatchKVStore).PutAllIfAllUnchanged(ctx,
				[]kvstore.Guard{{Key: key}}, []kvstore.KV{{Key: key, Value: []byte("v")}})
			return err
		},
	}
	eachRemote(t, func(t *testing.T, k remoteKind) {
		direct := c.resolver(t, k, certs).mustResolve(t, "acme")
		for _, name := range slices.Sorted(maps.Keys(writes)) {
			t.Run(name, func(t *testing.T) {
				p := newPath(t, k.network, k.addr(c.n))
				store := newRemoteResolver(t, k, p.addr, c.ca.Pool, certs).mustResolve(t, "acme")
				key := k.name + "/" + name
				p.hold()
				// No datagram tells a QUIC client that the path has ended, so there
				// the deadline does.
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				result := make(chan error, 1)
				go func() { result <- writes[name](ctx, store, key) }()
				for {
					if value, err := direct.Get(remoteContext(t), key); err != nil {
						t.Fatalf("Get: %v", err)
					} else if value != nil {
						break
					}
					if ctx.Err() != nil {
						t.Fatalf("the write did not arrive: %v", <-result)
					}
					time.Sleep(5 * time.Millisecond)
				}
				p.cut()
				err := <-result
				if err == nil {
					t.Fatal("the write reported success without an answer")
				}
				if errors.Is(err, sdk.ErrTenantStoreSealed) {
					t.Errorf("err = %T %v matches ErrTenantStoreSealed, and the write was applied", err, err)
				}
				if _, ok := errors.AsType[*transport.RequestError](err); !ok {
					t.Errorf("err = %T %v, want the transport's *transport.RequestError", err, err)
				}
			})
		}
	})
}

// TestRemoteTenantStore_DatabaseNotFound names a database the tenant does not
// have, while another tenant has one of that name. None is created.
func TestRemoteTenantStore_DatabaseNotFound(t *testing.T) {
	c := newRemoteCluster(t)
	acme, vault := c.newTenant(t, "acme"), c.newTenant(t, "vault")
	if _, err := vault.admin.Database().CreateDatabase(remoteContext(t), transport.CreateDatabaseRequest{Name: "ledger", Backend: "memory"}); err != nil {
		t.Fatalf("create database: %v", err)
	}
	certs := map[string]*tls.Certificate{"acme": c.newPrincipal(t, acme, "program", programPerms...)}
	eachRemote(t, func(t *testing.T, k remoteKind) {
		r := c.resolver(t, k, certs, withDatabase("ledger"))
		for range 2 {
			store, err := r.Resolve(remoteContext(t), "acme")
			assertRefused(t, store, err)
			missing, ok := errors.AsType[*transport.DatabaseNotFoundError](err)
			if !ok || missing.Name != "ledger" {
				t.Errorf("err = %T %v, want *transport.DatabaseNotFoundError of ledger", err, err)
			}
		}
	})
	if _, err := acme.admin.Database().GetDatabase(remoteContext(t), "ledger"); err == nil {
		t.Error("the resolver created the database")
	}
}

// TestRemoteTenantStore_PrincipalWithoutDatabasesReadRefused gives the program
// a principal that may read keys and not the database's description.
func TestRemoteTenantStore_PrincipalWithoutDatabasesReadRefused(t *testing.T) {
	c := newRemoteCluster(t)
	certs := map[string]*tls.Certificate{"acme": c.newPrincipal(t, c.newTenant(t, "acme"), "program", permission.KVGet)}
	eachRemote(t, func(t *testing.T, k remoteKind) {
		store, err := c.resolver(t, k, certs).Resolve(remoteContext(t), "acme")
		assertRefused(t, store, err)
		if _, ok := errors.AsType[*transport.DatabaseNotFoundError](err); ok {
			t.Errorf("err = %v says that the database is missing, want the server's refusal", err)
		}
	})
}

// TestRemoteTenantStore_EmptyIDNeedsTheSystemCredential resolves the empty id.
// It is the system tenant, which no other tenant's credential opens.
func TestRemoteTenantStore_EmptyIDNeedsTheSystemCredential(t *testing.T) {
	c := newRemoteCluster(t)
	createRecordsDB(t, c.op)
	acmes := c.newPrincipal(t, c.newTenant(t, "acme"), "program", programPerms...)
	systems := c.newSystemPrincipal(t, "program", programPerms...)
	eachRemote(t, func(t *testing.T, k remoteKind) {
		r := c.resolver(t, k, map[string]*tls.Certificate{"acme": acmes})
		store, err := r.Resolve(remoteContext(t), "")
		assertRefused(t, store, err)
		if missing, ok := errors.AsType[*sdk.TenantCredentialNotFoundError](err); !ok || missing.TenantID != sdk.SystemTenantID {
			t.Errorf("err = %T %v, want *TenantCredentialNotFoundError of the system tenant", err, err)
		}
		if want := []string{sdk.SystemTenantID}; !slices.Equal(r.creds.asked, want) {
			t.Errorf("the source was asked for %q, want %q", r.creds.asked, want)
		}

		r = c.resolver(t, k, map[string]*tls.Certificate{sdk.SystemTenantID: acmes})
		store, err = r.Resolve(remoteContext(t), "")
		assertRefused(t, store, err)
		assertMismatch(t, err, sdk.SystemTenantID, "acme")
		if got := r.dials.counts(); len(got) != 0 {
			t.Errorf("dials = %v, want none", got)
		}

		r = c.resolver(t, k, map[string]*tls.Certificate{sdk.SystemTenantID: systems, "acme": acmes})
		if err := r.mustResolve(t, "").Put(remoteContext(t), k.name, []byte("system")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if got, err := r.mustResolve(t, sdk.SystemTenantID).Get(remoteContext(t), k.name); err != nil || string(got) != "system" {
			t.Errorf("Get in the system tenant = %q, %v", got, err)
		}
		if got, err := r.mustResolve(t, "acme").Get(remoteContext(t), k.name); err != nil || got != nil {
			t.Errorf("Get in acme = %q, %v, want no value", got, err)
		}
		if got, want := r.dials.counts(), map[string]int{sdk.SystemTenantID: 1, "acme": 1}; !maps.Equal(got, want) {
			t.Errorf("dials = %v, want %v", got, want)
		}
	})
}
