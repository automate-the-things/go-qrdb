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

package serviceprincipal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var (
	issuerA = strings.Repeat("a1", issuerSize)
	issuerB = strings.Repeat("b2", issuerSize)
)

// memSecrets is a credential store per tenant.
type memSecrets struct {
	mu       sync.Mutex
	held     map[string][]byte
	strategy string
	// Each error, when set, fails its call; storeErr after the value is kept.
	storeErr, readErr, deleteErr, strategyErr error
}

func newSecrets() *memSecrets {
	return &memSecrets{held: map[string][]byte{}, strategy: credentials.StrategyBarrier}
}

func (m *memSecrets) key(ctx context.Context, name string) string {
	return tenant.FromContext(ctx) + "|" + name
}

func (m *memSecrets) CredentialStore(ctx context.Context, name string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held[m.key(ctx, name)] = bytes.Clone(value)
	return m.storeErr
}

func (m *memSecrets) CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.readErr != nil {
		return nil, m.readErr
	}
	v, ok := m.held[m.key(ctx, name)]
	if !ok {
		return nil, credentials.ErrCredentialNotFound
	}
	return secure.NewBufferFromBytes(bytes.Clone(v))
}

func (m *memSecrets) CredentialDelete(ctx context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deleteErr != nil {
		return m.deleteErr
	}
	k := m.key(ctx, name)
	if _, ok := m.held[k]; !ok {
		return credentials.ErrCredentialNotFound
	}
	delete(m.held, k)
	return nil
}

func (m *memSecrets) CredentialStrategy(context.Context) (string, error) {
	return m.strategy, m.strategyErr
}

func newBinding(t *testing.T) (*faultKV, *memSecrets, Store) {
	t.Helper()
	kv, secrets := &faultKV{MemoryKVStore: kvstore.NewMemoryKVStore()}, newSecrets()
	s, err := NewStore(kv, WithSecretStore(secrets))
	if err != nil {
		t.Fatal(err)
	}
	return kv, secrets, s
}

func bind(s Store, ctx context.Context, id, issuer, name string) (*ServicePrincipal, error) {
	return s.BindCertificate(ctx, &BindCertificateRequest{ID: id, Name: name, Issuer: issuer})
}

func mustBind(t *testing.T, s Store, ctx context.Context, id, issuer, name string) *ServicePrincipal {
	t.Helper()
	p, err := bind(s, ctx, id, issuer, name)
	if err != nil {
		t.Fatalf("BindCertificate(%s): %v", name, err)
	}
	return p
}

func TestCertificateIsBoundToOnePrincipal(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx := in("acme")
	p, q := mustCreate(t, s, ctx, "billing"), mustCreate(t, s, ctx, "mail")
	bound := mustBind(t, s, ctx, p.ID, strings.ToUpper(issuerA), "worker")
	if len(bound.Credentials) != 1 {
		t.Fatalf("bound = %+v, want one credential", bound)
	}
	c := bound.Credentials[0]
	if c.ID == "" || c.Kind != CredentialCertificate || c.Name != "worker" || c.Issuer != issuerA || c.SecretRef != "" || c.CreatedAt.IsZero() {
		t.Fatalf("credential = %+v", c)
	}
	for _, id := range []string{p.ID, q.ID} {
		_, err := bind(s, ctx, id, issuerA, "worker")
		wantAs[*CertificateBoundError](t, "second bind", err)
	}
	// Another issuer, another name and another tenant are other certificates.
	mustBind(t, s, ctx, q.ID, issuerB, "worker")
	mustBind(t, s, ctx, q.ID, issuerA, "other")
	r := mustCreate(t, s, in("other"), "billing")
	foreign := mustBind(t, s, in("other"), r.ID, issuerA, "worker").Credentials[0]

	if got, err := s.Unbind(ctx, p.ID, c.ID); err != nil || len(got.Credentials) != 0 {
		t.Fatalf("Unbind = %+v, %v", got, err)
	}
	_, err := s.Unbind(ctx, p.ID, c.ID)
	wantAs[*CredentialNotFoundError](t, "second Unbind", err)
	mustBind(t, s, ctx, q.ID, issuerA, "worker")

	// A delete releases every certificate of the record.
	if _, err := s.Delete(ctx, q.ID); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{certificateKey("acme", issuerA, "worker"), certificateKey("acme", issuerB, "worker"), certificateKey("acme", issuerA, "other")} {
		if held, err := kv.Get(ctx, key); err != nil || held != nil {
			t.Fatalf("%s after Delete = %q, %v, want it released", key, held, err)
		}
	}
	if held, err := kv.Get(ctx, certificateKey("other", issuerA, "worker")); err != nil || !bytes.Equal(held, certificateClaim(r.ID, foreign.ID)) {
		t.Fatalf("another tenant's binding = %q, %v, want it untouched", held, err)
	}
}

func TestClientCredentialSecretIsOnlyInTheCredentialStore(t *testing.T) {
	kv, secrets, s := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "billing")
	made, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(made.Secret) < 43 || made.ClientID != "acme/"+p.ID+"/"+made.CredentialID {
		t.Fatalf("made = %q with a secret of %d characters", made.ClientID, len(made.Secret))
	}
	ref := p.ID + "/" + made.CredentialID
	if got := secrets.held["acme|"+ref]; string(got) != made.Secret || len(secrets.held) != 1 {
		t.Fatalf("the credential store does not hold the secret alone under %s", ref)
	}
	got, err := s.Get(ctx, p.ID)
	if err != nil || len(got.Credentials) != 1 {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if c := got.Credentials[0]; c.ID != made.CredentialID || c.Kind != CredentialClient || c.SecretRef != ref {
		t.Fatalf("credential = %+v", c)
	}
	list, err := s.List(ctx, &ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for what, v := range map[string]any{"Get": got, "List": list, "create's record": made.ServicePrincipal} {
		data, err := json.Marshal(v)
		if err != nil || bytes.Contains(data, []byte(made.Secret)) {
			t.Fatalf("%s holds the secret (%v)", what, err)
		}
	}
	keys := 0
	if err := kv.Scan(ctx, "", func(key string, value []byte) error {
		keys++
		if strings.Contains(key, made.Secret) || bytes.Contains(value, []byte(made.Secret)) {
			t.Errorf("the record store holds the secret under %s", key)
		}
		return nil
	}); err != nil || keys < 2 {
		t.Fatalf("scanned %d keys, %v", keys, err)
	}
	second, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil || second.Secret == made.Secret || second.CredentialID == made.CredentialID {
		t.Fatalf("a second credential repeats the first (%v)", err)
	}
	if _, err := s.Unbind(ctx, p.ID, made.CredentialID); err != nil || len(secrets.held) != 1 {
		t.Fatalf("Unbind left %d secrets, %v, want the other's", len(secrets.held), err)
	}
	if _, err := s.Delete(ctx, p.ID); err != nil || len(secrets.held) != 0 {
		t.Fatalf("Delete left %d secrets, %v", len(secrets.held), err)
	}
}

func TestCredentialsOfAnotherTenantAreRefused(t *testing.T) {
	kv, secrets, s := newBinding(t)
	p := mustCreate(t, s, in("acme"), "billing")
	c := mustBind(t, s, in("acme"), p.ID, issuerA, "worker").Credentials[0]
	for _, ctx := range []context.Context{in("other"), context.Background()} {
		_, err := bind(s, ctx, p.ID, issuerB, "worker")
		wantAs[*NotFoundError](t, "foreign BindCertificate", err)
		_, err = s.CreateClientCredential(ctx, p.ID)
		wantAs[*NotFoundError](t, "foreign CreateClientCredential", err)
		_, err = s.Unbind(ctx, p.ID, c.ID)
		wantAs[*NotFoundError](t, "foreign Unbind", err)
	}
	if held, err := kv.Get(in("acme"), certificateKey("other", issuerB, "worker")); err != nil || held != nil {
		t.Fatalf("a refused bind left the claim %q, %v", held, err)
	}
	if got, err := s.Get(in("acme"), p.ID); err != nil || len(got.Credentials) != 1 || len(secrets.held) != 0 {
		t.Fatalf("after foreign writes = %+v, %v, %d secrets", got, err, len(secrets.held))
	}
}

func TestCredentialValidation(t *testing.T) {
	_, _, s := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	_, err := s.BindCertificate(ctx, nil)
	wantAs[*ValidationError](t, "BindCertificate(nil)", err)
	for _, issuer := range []string{"", "xyz", issuerA[2:], issuerA + "00", strings.Repeat("zz", issuerSize)} {
		_, err := bind(s, ctx, p.ID, issuer, "w")
		wantAs[*ValidationError](t, "issuer "+issuer, err)
	}
	for _, name := range []string{"", "a/b", ".."} {
		_, err := bind(s, ctx, p.ID, issuerA, name)
		wantAs[*ValidationError](t, "name "+name, err)
	}
	_, err = bind(s, ctx, "", issuerA, "w")
	wantAs[*ValidationError](t, "BindCertificate of no id", err)
	_, err = s.CreateClientCredential(ctx, "")
	wantAs[*ValidationError](t, "CreateClientCredential of no id", err)
	_, err = s.Unbind(ctx, p.ID, "")
	wantAs[*ValidationError](t, "Unbind of no credential", err)
	for i := range maxCredentials {
		mustBind(t, s, ctx, p.ID, issuerA, "w"+strconv.Itoa(i))
	}
	_, err = bind(s, ctx, p.ID, issuerA, "one-more")
	wantAs[*ValidationError](t, "bind past the bound", err)
	mustBind(t, s, ctx, mustCreate(t, s, ctx, "b").ID, issuerA, "one-more")
}

func TestCredentialGate(t *testing.T) {
	inactive := errors.New("not active")
	gate := inactive
	secrets := newSecrets()
	s, err := NewStore(kvstore.NewMemoryKVStore(), WithSecretStore(secrets), WithCredentialGate(func() error { return gate }))
	if err != nil {
		t.Fatal(err)
	}
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	if _, err := bind(s, ctx, p.ID, issuerA, "w"); !errors.Is(err, inactive) {
		t.Fatalf("BindCertificate before activation = %v", err)
	}
	if _, err := s.CreateClientCredential(ctx, p.ID); !errors.Is(err, inactive) || len(secrets.held) != 0 {
		t.Fatalf("CreateClientCredential before activation = %v", err)
	}
	gate = nil
	mustBind(t, s, ctx, p.ID, issuerA, "w")
}

func TestClientCredentialNeedsAStoreThatKeepsIt(t *testing.T) {
	_, secrets, s := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	secrets.strategy = credentials.StrategyManual
	if _, err := s.CreateClientCredential(ctx, p.ID); !errors.Is(err, ErrNoSecretStore) {
		t.Fatalf("under the manual strategy = %v", err)
	}
	secrets.strategyErr = errDown
	if _, err := s.CreateClientCredential(ctx, p.ID); !errors.Is(err, errDown) {
		t.Fatalf("with the credential store down = %v", err)
	}
	if len(secrets.held) != 0 {
		t.Fatal("a refused create stored a secret")
	}
	_, none := newFault(t)
	p = mustCreate(t, none, ctx, "a")
	if _, err := none.CreateClientCredential(ctx, p.ID); !errors.Is(err, ErrNoSecretStore) {
		t.Fatalf("with no credential store = %v", err)
	}
}

func TestInterruptedBind(t *testing.T) {
	kv, secrets, s := newBinding(t)
	ctx := in("acme")
	p, q := mustCreate(t, s, ctx, "a"), mustCreate(t, s, ctx, "b")

	// A failed claim and a failed record write each free the certificate.
	kv.put = func(string) (bool, error) { return true, errDown }
	if _, err := bind(s, ctx, p.ID, issuerA, "w"); !errors.Is(err, errDown) {
		t.Fatalf("bind with the claim failing = %v", err)
	}
	kv.put = nil
	kv.swap = func(string) (bool, error) { return true, errDown }
	if _, err := bind(s, ctx, p.ID, issuerA, "w"); !errors.Is(err, errDown) {
		t.Fatalf("bind with the write failing = %v", err)
	}
	if _, err := s.CreateClientCredential(ctx, p.ID); !errors.Is(err, errDown) || len(secrets.held) != 0 {
		t.Fatalf("client credential with the write failing = %v, %d secrets left", err, len(secrets.held))
	}
	kv.swap = nil
	b := mustBind(t, s, ctx, q.ID, issuerA, "w").Credentials[0]
	if _, err := s.Unbind(ctx, q.ID, b.ID); err != nil {
		t.Fatal(err)
	}

	// A claim a crash left is completed by its principal, refused to others.
	if _, err := kv.PutIfAbsent(ctx, certificateKey("acme", issuerA, "w"), certificateClaim(p.ID, uuid.NewString())); err != nil {
		t.Fatal(err)
	}
	_, err := bind(s, ctx, q.ID, issuerA, "w")
	wantAs[*CertificateBoundError](t, "bind of a claimed certificate", err)

	// A bind that fails after a concurrent one made the binding keeps its claim.
	kv.put = func(string) (bool, error) {
		kv.put = nil
		mustBind(t, s, ctx, p.ID, issuerA, "w")
		return true, errDown
	}
	if _, err := bind(s, ctx, p.ID, issuerA, "w"); !errors.Is(err, errDown) {
		t.Fatalf("bind = %v", err)
	}
	if got, err := LoginLookup(s).ServiceByCertificate(ctx, "acme", issuerA, "w"); err != nil || got.PrincipalID != p.ID {
		t.Fatalf("login by the binding = %+v, %v, want its claim kept", got, err)
	}

	// The claim cannot be read.
	kv.get = func(key string) error {
		if strings.HasPrefix(key, keyPrefixCertificate) {
			return errDown
		}
		return nil
	}
	if _, err := bind(s, ctx, q.ID, issuerA, "w"); !errors.Is(err, errDown) {
		t.Fatalf("bind with the claim unreadable = %v", err)
	}
	kv.get = nil

	secrets.storeErr = errDown
	if _, err := s.CreateClientCredential(ctx, p.ID); !errors.Is(err, errDown) || len(secrets.held) != 0 {
		t.Fatalf("client credential with the secret failing = %v, %d secrets left", err, len(secrets.held))
	}
}

func TestInterruptedUnbind(t *testing.T) {
	kv, secrets, s := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	cert := mustBind(t, s, ctx, p.ID, issuerA, "w").Credentials[0]
	made, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	kv.del = func(key string) (bool, error) { return strings.HasPrefix(key, keyPrefixCertificate), errDown }
	secrets.deleteErr = errDown
	for _, id := range []string{cert.ID, made.CredentialID} {
		if _, err := s.Unbind(ctx, p.ID, id); !errors.Is(err, errDown) {
			t.Fatalf("Unbind = %v", err)
		}
	}
	if _, err := s.Delete(ctx, p.ID); !errors.Is(err, errDown) {
		t.Fatalf("Delete = %v", err)
	}
	if got, err := s.Get(ctx, p.ID); err != nil || len(got.Credentials) != 2 {
		t.Fatalf("after failed unbinds = %+v, %v", got, err)
	}
	kv.del, secrets.deleteErr = nil, nil
	// The record write fails after the credential stopped working: a retry
	// finds nothing left to revoke and finishes.
	kv.swap = func(string) (bool, error) { return true, errDown }
	for _, id := range []string{cert.ID, made.CredentialID} {
		if _, err := s.Unbind(ctx, p.ID, id); !errors.Is(err, errDown) {
			t.Fatalf("Unbind = %v", err)
		}
	}
	if held, err := kv.Get(ctx, certificateKey("acme", issuerA, "w")); err != nil || held != nil || len(secrets.held) != 0 {
		t.Fatalf("a half-done unbind left claim %q, %v, %d secrets", held, err, len(secrets.held))
	}
	kv.swap = func(string) (bool, error) { return true, nil }
	_, err = s.Unbind(ctx, p.ID, cert.ID)
	wantAs[*ConflictError](t, "Unbind that always loses", err)
	kv.swap = nil
	for _, id := range []string{cert.ID, made.CredentialID} {
		if _, err := s.Unbind(ctx, p.ID, id); err != nil {
			t.Fatalf("retried Unbind: %v", err)
		}
	}
}

// A bind that meets an unbind after it released the claim leaves no claim
// behind: one without a binding would keep the certificate from every other
// record.
func TestBindDuringUnbindLeavesNoClaim(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx := in("acme")
	p, q := mustCreate(t, s, ctx, "a"), mustCreate(t, s, ctx, "b")
	cert := mustBind(t, s, ctx, p.ID, issuerA, "w").Credentials[0]
	kv.swap = func(string) (bool, error) {
		kv.swap = nil
		_, err := bind(s, ctx, p.ID, issuerA, "w")
		wantAs[*CertificateBoundError](t, "bind during the unbind", err)
		return false, nil
	}
	if _, err := s.Unbind(ctx, p.ID, cert.ID); err != nil {
		t.Fatal(err)
	}
	mustBind(t, s, ctx, q.ID, issuerA, "w")
}

// An unbind that stalls before it releases the claim, while another one
// removes the binding and a new one is made, leaves the new one its claim.
func TestStaleUnbindKeepsTheClaimOfANewerBinding(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	first := mustBind(t, s, ctx, p.ID, issuerA, "w").Credentials[0]
	var second Credential
	kv.del = func(string) (bool, error) {
		kv.del = nil
		if _, err := s.Unbind(ctx, p.ID, first.ID); err != nil {
			t.Fatal(err)
		}
		second = mustBind(t, s, ctx, p.ID, issuerA, "w").Credentials[0]
		return true, nil
	}
	_, err := s.Unbind(ctx, p.ID, first.ID)
	wantAs[*CredentialNotFoundError](t, "the stale unbind", err)
	got, err := LoginLookup(s).ServiceByCertificate(ctx, "acme", issuerA, "w")
	if err != nil || got.CredentialID != second.ID {
		t.Fatalf("login by the newer binding = %+v, %v", got, err)
	}
	if _, err := s.Unbind(ctx, p.ID, second.ID); err != nil {
		t.Fatal(err)
	}
}

// A credential whose unbind was interrupted after it stopped working is
// refused by every login, the forwarded one included, though the record still
// lists it. What cannot be read is a failure and no verdict.
func TestRemovedCredentialIsRefusedByEveryLogin(t *testing.T) {
	kv, secrets, s := newBinding(t)
	ctx, look := in("acme"), LoginLookup(s)
	p := mustCreate(t, s, ctx, "a")
	cert := mustBind(t, s, ctx, p.ID, issuerA, "w").Credentials[0]
	made, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	forwarded := func(id string) error {
		_, err := look.ServiceByCredential(ctx, "acme", p.ID, id)
		return err
	}
	var refused *auth.ServiceLoginRefusedError
	kv.get = func(key string) error {
		if strings.HasPrefix(key, keyPrefixCertificate) {
			return errDown
		}
		return nil
	}
	secrets.readErr = errDown
	for _, id := range []string{cert.ID, made.CredentialID} {
		if err := forwarded(id); !errors.Is(err, errDown) || errors.As(err, &refused) {
			t.Fatalf("forwarded login with the store down = %v, want the failure itself", err)
		}
	}
	kv.get, secrets.readErr = nil, nil
	for _, id := range []string{cert.ID, made.CredentialID} {
		if err := forwarded(id); err != nil {
			t.Fatalf("forwarded login = %v", err)
		}
	}
	kv.swap = func(string) (bool, error) { return true, errDown }
	for _, id := range []string{cert.ID, made.CredentialID} {
		if _, err := s.Unbind(ctx, p.ID, id); !errors.Is(err, errDown) {
			t.Fatalf("Unbind = %v", err)
		}
		wantRefused(t, "forwarded login of an unbound credential", forwarded(id), refusedRemoved)
	}
	_, err = look.ServiceByCertificate(ctx, "acme", issuerA, "w")
	wantRefused(t, "login by the unbound certificate", err, refusedCertificate)
	_, err = look.ServiceByClientCredential(ctx, made.ClientID, []byte(made.Secret))
	wantRefused(t, "login by the unbound client credential", err, refusedClient)
}

func TestRevokeRefusesWhatItCannotRevoke(t *testing.T) {
	kv, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	for kind, check := range map[CredentialKind]func(error){
		CredentialClient: func(err error) {
			if !errors.Is(err, ErrNoSecretStore) {
				t.Fatalf("Delete with no credential store = %v", err)
			}
		},
		"future": func(err error) { wantAs[*StoreError](t, "Delete with an unknown credential", err) },
	} {
		p.Credentials = []Credential{{ID: "c", Kind: kind}}
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := kv.Put(ctx, primaryKey("acme", p.ID), data); err != nil {
			t.Fatal(err)
		}
		_, err = s.Delete(ctx, p.ID)
		check(err)
	}
}

func TestConcurrentBindsOfOneCertificate(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx := in("acme")
	var ids []string
	for _, n := range []string{"a", "b", "c", "d"} {
		ids = append(ids, mustCreate(t, s, ctx, n).ID)
	}
	var wg sync.WaitGroup
	won := make([]bool, 16)
	for i := range won {
		wg.Go(func() {
			_, err := bind(s, ctx, ids[i%len(ids)], issuerA, "w")
			var bound *CertificateBoundError
			if won[i] = err == nil; !won[i] && !errors.As(err, &bound) {
				t.Errorf("bind = %v, want CertificateBoundError", err)
			}
		})
	}
	wg.Wait()
	list, err := s.List(ctx, &ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var holders []string
	for _, p := range list.ServicePrincipals {
		for range p.Credentials {
			holders = append(holders, p.ID)
		}
	}
	held, err := kv.Get(ctx, certificateKey("acme", issuerA, "w"))
	if err != nil || len(holders) != 1 || !strings.HasPrefix(string(held), holders[0]+"/") || !slices.Contains(won, true) {
		t.Fatalf("bound to %v, claim %q, %v; want one holder", holders, held, err)
	}
}

func TestCredentialVerbsOnASealedTenant(t *testing.T) {
	s, err := NewRoutingStore(resolver{}, WithSecretStore(newSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := in("sealed")
	_, e1 := bind(s, ctx, "x", issuerA, "w")
	_, e2 := s.CreateClientCredential(ctx, "x")
	_, e3 := s.Unbind(ctx, "x", "y")
	for i, err := range []error{e1, e2, e3} {
		if !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("verb %d = %v, want ErrTenantSealed", i, err)
		}
	}
}

func TestCredentialAudit(t *testing.T) {
	_, _, plain := newBinding(t)
	log := &recorder{}
	s := WithAudit(plain, log, audit.FailClosed)
	ctx := auth.WithIdentity(in("acme"), &auth.Identity{Subject: "7", TenantID: "acme"})
	p := mustCreate(t, plain, ctx, "a")
	c := mustBind(t, s, ctx, p.ID, strings.ToUpper(issuerA), "w").Credentials[0]
	made, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Unbind(ctx, p.ID, c.ID); err != nil {
		t.Fatal(err)
	}
	want := []struct{ action, credential string }{
		{AuditActionBindCertificate, c.ID},
		{AuditActionCreateClientCredential, made.CredentialID},
		{AuditActionUnbindCredential, c.ID},
	}
	events := log.done()
	if len(events) != len(want) || len(log.events) != 2*len(want) {
		t.Fatalf("%q, want each verb permitted and done", log.outcomes())
	}
	for i, ev := range log.events {
		if data, err := json.Marshal(ev); err != nil || bytes.Contains(data, []byte(made.Secret)) {
			t.Fatalf("event %d holds the secret (%v)", i, err)
		}
	}
	for i, ev := range events {
		if ev.Action != want[i].action || ev.Actor != "7" || ev.TenantID != "acme" || ev.Resource != "service_principal:"+p.ID ||
			ev.Attributes["credential_id"] != want[i].credential || ev.Attributes["name"] != "a" {
			t.Fatalf("event %d = %+v, want %+v", i, ev, want[i])
		}
	}
	if a := events[0].Attributes; a["certificate_name"] != "w" || a["certificate_issuer"] != issuerA {
		t.Fatalf("bind attributes = %v", a)
	}
	// A refused verb is not recorded as done.
	_, e1 := bind(s, ctx, "ghost", issuerB, "w")
	_, e2 := s.CreateClientCredential(ctx, "ghost")
	_, e3 := s.Unbind(ctx, "ghost", c.ID)
	for _, err := range []error{e1, e2, e3} {
		wantAs[*NotFoundError](t, "a verb on no record", err)
	}
	if got := log.done(); len(got) != len(want) {
		t.Fatalf("a failed verb was audited as done: %+v", got[len(want):])
	}
}

// changes are the changes of the principal p, which holds the credential c.
func changes(s Store, ctx context.Context, p *ServicePrincipal, c string) map[string]func() error {
	return map[string]func() error{
		"create":        func() error { _, err := s.Create(ctx, &CreateRequest{Name: "other"}); return err },
		"disable":       func() error { _, err := s.Disable(ctx, p.ID); return err },
		"delete":        func() error { _, err := s.Delete(ctx, p.ID); return err },
		"bind":          func() error { _, err := bind(s, ctx, p.ID, issuerB, "v"); return err },
		"create client": func() error { _, err := s.CreateClientCredential(ctx, p.ID); return err },
		"unbind":        func() error { _, err := s.Unbind(ctx, p.ID, c); return err },
	}
}

// requireUnchanged checks that the tenant's one record is p.
func requireUnchanged(t *testing.T, plain Store, ctx context.Context, p *ServicePrincipal) {
	t.Helper()
	all, err := plain.List(ctx, &ListRequest{})
	if err != nil || len(all.ServicePrincipals) != 1 || !reflect.DeepEqual(all.ServicePrincipals[0], p) {
		t.Fatalf("records = %+v, %v; want only %+v", all, err, p)
	}
}

// TestCredentialChangesNeedAnAuditSink: nothing records a change of a
// principal's credentials, so none is made. A record with no credential needs
// no sink.
func TestCredentialChangesNeedAnAuditSink(t *testing.T) {
	_, _, plain := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, plain, ctx, "a")
	p = mustBind(t, plain, ctx, p.ID, issuerA, "w")
	s := WithAudit(plain, nil, audit.FailOpen)
	verbs := changes(s, ctx, p, p.Credentials[0].ID)
	for _, verb := range []string{"bind", "create client", "unbind", "delete"} {
		if err := verbs[verb](); !errors.Is(err, ErrNoAuditSink) {
			t.Errorf("%s without an audit sink = %v, want ErrNoAuditSink", verb, err)
		}
		requireUnchanged(t, plain, ctx, p)
	}
	q := mustCreate(t, s, ctx, "b")
	_, e1 := s.Disable(ctx, q.ID)
	_, e2 := s.Delete(ctx, q.ID)
	if err := errors.Join(e1, e2); err != nil {
		t.Fatalf("a record without credentials: %v", err)
	}
	_, err := s.Delete(ctx, q.ID)
	wantAs[*NotFoundError](t, "Delete of a deleted one", err)
}

// TestDeleteWithoutAnAuditSinkKeepsACredentialAddedMeanwhile: the delete is
// decided on the record it removes, so a credential bound while it runs stays,
// with the record and its name.
func TestDeleteWithoutAnAuditSinkKeepsACredentialAddedMeanwhile(t *testing.T) {
	for _, before := range []string{keyPrefixName, keyPrefixPrimary} {
		t.Run(before, func(t *testing.T) {
			kv, _, plain := newBinding(t)
			ctx := in("acme")
			p := mustCreate(t, plain, ctx, "a")
			kv.del = func(key string) (bool, error) {
				if strings.HasPrefix(key, before) {
					kv.del = nil
					p = mustBind(t, plain, ctx, p.ID, issuerA, "w")
				}
				return false, nil
			}
			if _, err := WithAudit(plain, nil, audit.FailOpen).Delete(ctx, p.ID); !errors.Is(err, ErrNoAuditSink) {
				t.Fatalf("Delete = %v, want ErrNoAuditSink", err)
			}
			requireUnchanged(t, plain, ctx, p)
			if got, err := plain.GetByName(ctx, "a"); err != nil || !reflect.DeepEqual(got, p) {
				t.Fatalf("GetByName = %+v, %v, want %+v", got, err, p)
			}
			held, err := kv.Get(ctx, certificateKey("acme", issuerA, "w"))
			if want := certificateClaim(p.ID, p.Credentials[0].ID); err != nil || !bytes.Equal(held, want) {
				t.Fatalf("claim = %q, %v, want %q", held, err, want)
			}
		})
	}
}

// foreignStore is a Store of another package.
type foreignStore struct{ Store }

// TestDeleteWithoutAnAuditSinkOnAnotherStore: a store that cannot decide the
// delete on the record it removes makes none.
func TestDeleteWithoutAnAuditSinkOnAnotherStore(t *testing.T) {
	_, plain := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, plain, ctx, "a")
	if _, err := WithAudit(foreignStore{plain}, nil, audit.FailOpen).Delete(ctx, p.ID); !errors.Is(err, ErrNoAuditSink) {
		t.Fatalf("Delete = %v, want ErrNoAuditSink", err)
	}
	requireUnchanged(t, plain, ctx, p)
}

// TestChangeWithoutItsRecord: under the fail-closed posture a change whose
// record cannot be written is not made; under fail-open it is.
func TestChangeWithoutItsRecord(t *testing.T) {
	_, _, plain := newBinding(t)
	ctx := in("acme")
	p := mustCreate(t, plain, ctx, "a")
	p = mustBind(t, plain, ctx, p.ID, issuerA, "w")
	log := &recorder{err: errDown}
	for verb, do := range changes(WithAudit(plain, log, audit.FailClosed), ctx, p, p.Credentials[0].ID) {
		err := do()
		wantAs[*audit.GateError](t, verb, err)
		if !errors.Is(err, errDown) {
			t.Errorf("%s = %v, want the sink's error in it", verb, err)
		}
		requireUnchanged(t, plain, ctx, p)
	}
	open := changes(WithAudit(plain, log, audit.FailOpen), ctx, p, p.Credentials[0].ID)
	for _, verb := range []string{"create", "bind", "create client", "unbind", "disable", "delete"} {
		if err := open[verb](); err != nil {
			t.Errorf("%s under fail-open = %v", verb, err)
		}
	}
}

func TestParseClientID(t *testing.T) {
	p, c := uuid.NewString(), uuid.NewString()
	for _, tenantID := range []string{"acme", "a/b"} {
		gotT, gotP, gotC, ok := parseClientID(clientID(tenantID, p, c))
		if !ok || gotT != tenantID || gotP != p || gotC != c {
			t.Fatalf("parseClientID = %q %q %q %v", gotT, gotP, gotC, ok)
		}
	}
	for _, id := range []string{"", "alice", p + "/" + c, "/" + p + "/" + c, "acme/" + p, "acme/x/" + c, "acme/" + p + "/x"} {
		if _, _, _, ok := parseClientID(id); ok {
			t.Errorf("parseClientID(%q) accepted it", id)
		}
	}
}

func TestCredentialErrorTexts(t *testing.T) {
	for want, err := range map[string]error{
		`serviceprincipal: certificate "n" of issuer "i" is bound already`: &CertificateBoundError{Name: "n", Issuer: "i"},
		`serviceprincipal: "p" has no credential "c"`:                      &CredentialNotFoundError{ID: "c", PrincipalID: "p"},
	} {
		if err.Error() != want {
			t.Errorf("Error() = %q, want %q", err, want)
		}
	}
}
