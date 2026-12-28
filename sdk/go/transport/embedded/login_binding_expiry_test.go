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

package embedded

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// certificateChallenger is an mtls authenticator that issues challenges and
// keeps the last request it was handed. It takes the place of the built-in mtls
// verifier, which issues none.
type certificateChallenger struct {
	calls int
	last  transport.LoginChallengeRequest
}

func (*certificateChallenger) Type() transport.FactorType { return transport.FactorTypeMTLS }

func (*certificateChallenger) Verify(context.Context, *auth.AuthFactor, transport.VerifyChallenge) error {
	return &auth.InvalidFactorError{Reason: "this authenticator only issues challenges"}
}

func (c *certificateChallenger) BeginChallenge(_ context.Context, req transport.LoginChallengeRequest) ([]byte, map[string]string, time.Time, error) {
	c.calls++
	c.last = req
	return []byte("challenge"), nil, time.Time{}, nil
}

// TestBeginLogin_ExpiredCertificateFactorNotHanded: the factor of a certificate
// binding past its NotAfter is not handed to the challenger, from the first
// login after that instant and with its record still stored.
func TestBeginLogin_ExpiredCertificateFactorNotHanded(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	users, err := user.NewStore(store, dao.NewAtomicIncrementGenerator(1))
	if err != nil {
		t.Fatalf("user.NewStore: %v", err)
	}
	factors, err := service.NewUserAuthFactorService(service.UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	ch := &certificateChallenger{}
	tr, err := New(newMockKVService(), &mockAdminService{},
		WithFactorVerifier(ch), WithUserService(users), WithUserAuthFactorService(factors))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	alice, err := users.CreateUser(ctx, &user.CreateUserRequest{Username: "alice", Email: "alice@example.com"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	lasting := user.ComputeSPKIThumbprint(failClosedCert(t, "lasting"))
	expiring := user.ComputeSPKIThumbprint(failClosedCert(t, "expiring"))
	if _, err := users.AddCertBinding(ctx, alice.ID, lasting, 0); err != nil {
		t.Fatalf("AddCertBinding(lasting): %v", err)
	}
	// Three seconds, cut to a whole one: at least two are left.
	notAfter := time.Now().Add(3 * time.Second).Unix()
	if _, err := users.AddCertBinding(ctx, alice.ID, expiring, notAfter); err != nil {
		t.Fatalf("AddCertBinding(expiring): %v", err)
	}

	handed := func() []string {
		t.Helper()
		calls := ch.calls
		if _, err := tr.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{
			Type: transport.FactorTypeMTLS, Hint: "alice@example.com",
		}); err != nil {
			t.Fatalf("BeginLogin: %v", err)
		}
		if ch.calls != calls+1 {
			t.Fatalf("the challenger was asked %d time(s), want 1", ch.calls-calls)
		}
		ids := make([]string, 0, len(ch.last.Factors))
		for _, f := range ch.last.Factors {
			ids = append(ids, f.ID)
		}
		slices.Sort(ids)
		return ids
	}

	both := []string{"mtls-" + lasting, "mtls-" + expiring}
	slices.Sort(both)
	if got := handed(); !slices.Equal(got, both) {
		t.Fatalf("before NotAfter the challenger was handed %v, want %v", got, both)
	}
	time.Sleep(time.Until(time.Unix(notAfter, 0)))
	if got, want := handed(), []string{"mtls-" + lasting}; !slices.Equal(got, want) {
		t.Fatalf("after NotAfter the challenger was handed %v, want %v", got, want)
	}

	kept, err := store.List(ctx, "__sys:auth/factors/mtls-"+expiring)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(kept) != 1 {
		t.Fatalf("the store holds %d record(s) of the expired factor, want 1: a cleanup hid it", len(kept))
	}
}
