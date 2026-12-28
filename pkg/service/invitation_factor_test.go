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

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/invite"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// inviteRaceRounds is how often each race between a redemption and another
// writer of the same account is run.
const inviteRaceRounds = 200

// A first-factor batch whose account, factor set, credential or primary key
// changed after it was prepared writes nothing, and it decides that itself:
// it reads nothing before it answers.
func TestFirstFactorCommit_GuardLostWritesNothing(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	for name, interfere := range map[string]func(f *redemptionFixture, userID uint64) error{
		"account changed": func(f *redemptionFixture, userID uint64) error {
			_, err := f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: userID, Name: "Alice"})
			return err
		},
		"another factor of the user": func(f *redemptionFixture, userID uint64) error {
			return f.direct.Add(ctx, userID, mtlsFactor("other", userID, []byte("other credential")))
		},
		"credential registered by another user": func(f *redemptionFixture, _ uint64) error {
			taken := invitedPasskey("first")
			return f.direct.Add(ctx, 4242, &auth.AuthFactor{ID: "theirs", Type: taken.Type, Credential: taken.Credential})
		},
		"primary key taken": func(f *redemptionFixture, _ uint64) error {
			return f.base.Put(ctx, primaryKey("first"), []byte("{}"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			factor := invitedPasskey("first")
			factor.UserID = inv.UserID
			enrolment, err := f.factors.PrepareFirstFactor(ctx, "acme", factor, provedAttestation)
			if err != nil {
				t.Fatalf("PrepareFirstFactor: %v", err)
			}
			activation, err := f.users.(user.PendingActivationPreparer).PrepareActivation(ctx, inv.UserID)
			if err != nil {
				t.Fatalf("PrepareActivation: %v", err)
			}
			if err := interfere(f, inv.UserID); err != nil {
				t.Fatalf("interfere: %v", err)
			}
			before := dumpStore(t, f.base)
			f.tap.reset()

			if _, _, err := enrolment.Commit(ctx, activation); !errors.Is(err, errFirstFactorCommitLost) {
				t.Fatalf("err = %v, want errFirstFactorCommitLost", err)
			}
			requireUnchanged(t, f.base, before)
			if ops := f.tap.log(); len(ops) != 1 || ops[0].verb != verbBatch || !ops[0].writes() {
				t.Errorf("Commit made %+v, want one batch", ops)
			}
		})
	}
}

// Commit belongs to the account the factor was prepared for.
func TestFirstFactorCommit_RefusesAnotherAccountsActivation(t *testing.T) {
	f := newRedemptionFixture(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	alice, bob := f.invite(t, "alice"), f.invite(t, "bob")
	factor := invitedPasskey("first")
	factor.UserID = alice.UserID
	enrolment, err := f.factors.PrepareFirstFactor(ctx, "acme", factor, provedAttestation)
	if err != nil {
		t.Fatal(err)
	}
	other, err := f.users.(user.PendingActivationPreparer).PrepareActivation(ctx, bob.UserID)
	if err != nil {
		t.Fatal(err)
	}
	before := dumpStore(t, f.base)
	for name, activation := range map[string]*user.PendingActivation{"bob's": other, "none": nil} {
		if _, _, err := enrolment.Commit(ctx, activation); !errors.Is(err, auth.ErrInvalidFactor) {
			t.Errorf("%s: err = %v, want *auth.InvalidFactorError", name, err)
		}
	}
	requireUnchanged(t, f.base, before)
}

// The account is checked once and activated only while it is still what was
// checked. Enrol runs between the two, so a change made inside it is exactly
// a change after the check.
func TestRedeemInvitationWithFactor_AccountChangedAfterCheckRefused(t *testing.T) {
	grant := func(roleName string) func(*redemptionFixture, uint64) error {
		return func(f *redemptionFixture, userID uint64) error {
			_, err := f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: userID, RoleIDs: []string{f.ids["acme"][roleName]}})
			return err
		}
	}
	for name, change := range map[string]func(*redemptionFixture, uint64) error{
		"owner granted":            grant(role.RoleNameOwner),
		"security officer granted": grant(role.RoleNameSO),
		"certificate bound": func(f *redemptionFixture, userID uint64) error {
			_, err := f.users.AddCertBinding(f.admin("acme"), userID, strings.Repeat("A", 43), time.Now().Add(time.Hour).Unix())
			return err
		},
		"account disabled": func(f *redemptionFixture, userID uint64) error {
			return f.users.DisableUser(f.admin("acme"), userID)
		},
		"account renamed": func(f *redemptionFixture, userID uint64) error {
			_, err := f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: userID, Name: "Alice"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			key := f.accountKey(t, inv.UserID)
			var changed []byte
			_, err := redeemWith(context.Background(), f.redeemer, inv.Token,
				func(ctx context.Context, _ InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
					before, _ := f.base.Get(ctx, key)
					if err := change(f, inv.UserID); err != nil {
						t.Errorf("change: %v", err)
					}
					if changed, _ = f.base.Get(ctx, key); bytes.Equal(before, changed) {
						t.Error("the change left the account record as it was")
					}
					return invitedPasskey("first"), provedAttestation, nil
				})
			assertInvalidInvitation(t, err, name)
			if got, err := f.base.Get(context.Background(), key); err != nil || !bytes.Equal(got, changed) {
				t.Errorf("account = %q, %v; want what the change wrote, %q", got, err, changed)
			}
			if u := f.account(t, "acme", inv.UserID); u.Lifecycle == user.LifecycleActive && len(u.CertBindings) == 0 {
				t.Error("the account was activated")
			}
			requireNoFactorKeys(t, f.base)
			f.requireTrail(t, trailFailed...)
		})
	}

	t.Run("owner granted concurrently", func(t *testing.T) {
		f := newRedemptionFixture(t)
		won := 0
		for i := range inviteRaceRounds {
			inv := f.invite(t, fmt.Sprintf("user%d", i))
			id := fmt.Sprintf("passkey%d", i)
			var granted *user.User
			var grantErr, redeemErr error
			race(
				func() {
					granted, grantErr = f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: inv.UserID, RoleIDs: []string{f.ids["acme"][role.RoleNameOwner]}})
				},
				func() { _, redeemErr = f.redeem(inv.Token, id) },
			)
			active := f.account(t, "acme", inv.UserID).Lifecycle == user.LifecycleActive
			held, err := f.direct.ListStrict(context.Background(), inv.UserID)
			if err != nil {
				t.Fatal(err)
			}
			if active != (len(held) == 1) || active != (redeemErr == nil) {
				t.Fatalf("round %d: active = %t with %d factors, redemption error %v", i, active, len(held), redeemErr)
			}
			if grantErr == nil && granted.Lifecycle == user.LifecyclePending && redeemErr == nil {
				t.Fatalf("round %d: a pending account granted Owner was activated", i)
			}
			if redeemErr == nil {
				won++
			}
		}
		t.Logf("%d of %d redemptions came first", won, inviteRaceRounds)
	})
}

// race runs both at the same time and returns when both have.
func race(a, b func()) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, fn := range []func(){a, b} {
		wg.Go(func() {
			<-start
			fn()
		})
	}
	close(start)
	wg.Wait()
}

// unsupportedBatchStore offers the guarded batch in its type and refuses it on
// every call, as the server's adapter does over a state machine without it.
type unsupportedBatchStore struct{ *serialStore }

func (unsupportedBatchStore) PutAllIfUnchanged(context.Context, string, []byte, []kvstore.KV) (bool, error) {
	return false, &kvstore.GuardedBatchUnsupportedError{}
}

func (unsupportedBatchStore) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return false, &kvstore.GuardedBatchUnsupportedError{}
}

func TestRedeemInvitationWithFactor_StoreWithoutGuardedBatchKeepsToken(t *testing.T) {
	for name, wrap := range map[string]func(*serialStore) kvstore.KVStore{
		"refuses every batch": func(s *serialStore) kvstore.KVStore { return unsupportedBatchStore{s} },
		"has no batch method": func(s *serialStore) kvstore.KVStore { return s.MemoryKVStore },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			incapable := f.redeemerOver(t, f.routedFactors(t, f.wrapping(wrap)))
			for range 2 {
				if _, err := redeemWith(context.Background(), incapable, inv.Token, enrolling(invitedPasskey("first"))); !errors.Is(err, ErrUserAuthFactorAtomicStoreRequired) {
					t.Fatalf("err = %v, want ErrUserAuthFactorAtomicStoreRequired", err)
				}
				f.requireRedeemable(t, inv)
			}
			if _, err := f.redeem(inv.Token, "first"); err != nil {
				t.Fatalf("the same token on a capable store: %v", err)
			}
			f.requireActivatedWith(t, inv.UserID, "first")
		})
	}

	t.Run("probe fails", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		f.tap.batch = func(ctx context.Context, guards []kvstore.Guard, _ []kvstore.KV, next func(context.Context) (bool, error)) (bool, error) {
			if guards[0].Key == kvstore.GuardedBatchProbeKey {
				return false, errStoreIO
			}
			return next(ctx)
		}
		if _, err := f.redeem(inv.Token, "first"); !errors.Is(err, errStoreIO) {
			t.Fatalf("err = %v, want the store's", err)
		}
		f.requireRedeemable(t, inv)
		f.tap.heal()
		if _, err := f.redeem(inv.Token, "first"); err != nil {
			t.Fatalf("the probe's failure was remembered: %v", err)
		}
		f.requireActivatedWith(t, inv.UserID, "first")
	})
}

// A read that fails is never an answer: before the token is spent it refuses
// the redemption, and after it there is no read to fail.
func TestRedeemInvitationWithFactor_CredentialLookupFailureKeepsToken(t *testing.T) {
	passkey := invitedPasskey("first")
	failLookup := func(key string) func(*redemptionFixture, uint64) {
		return func(f *redemptionFixture, _ uint64) {
			f.tap.batch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV, next func(context.Context) (bool, error)) (bool, error) {
				if len(writes) == 0 && slices.ContainsFunc(guards, func(g kvstore.Guard) bool { return g.Key == key }) {
					return false, errStoreIO
				}
				return next(ctx)
			}
		}
	}
	for name, fault := range map[string]func(*redemptionFixture, uint64){
		"credential lookup": failLookup(lookupKeyFor(passkey.Type, passkey.Credential)),
		"key lookup":        failLookup(lookupKeyFor(passkey.Type, passkey.SPKICredential)),
		"factor set": func(f *redemptionFixture, userID uint64) {
			f.tap.get = func(_ context.Context, key string, next func() ([]byte, error)) ([]byte, error) {
				if key == factorSetKey(userID) {
					return nil, errStoreIO
				}
				return next()
			}
		},
		"user index": func(f *redemptionFixture, userID uint64) {
			f.tap.list = func(_ context.Context, prefix string, next func() ([]string, error)) ([]string, error) {
				if prefix == userIndexPrefix(userID) {
					return nil, errStoreIO
				}
				return next()
			}
		},
	} {
		t.Run(name+" fails", func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			fault(f, inv.UserID)
			if _, err := f.redeem(inv.Token, "first"); !errors.Is(err, errStoreIO) {
				t.Fatalf("err = %v, want the store's", err)
			}
			f.requireRedeemable(t, inv)
			for _, op := range factorOps(f.tap.log()) {
				if op.writes() {
					t.Errorf("the refused redemption wrote %v", op.keys)
				}
			}
			f.tap.heal()
			if _, err := f.redeem(inv.Token, "first"); err != nil {
				t.Fatalf("the same token once the store is healed: %v", err)
			}
			f.requireActivatedWith(t, inv.UserID, "first")
		})
	}

	t.Run("a lookup entry is never read", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		f.tap.get = func(_ context.Context, key string, next func() ([]byte, error)) ([]byte, error) {
			if strings.HasPrefix(key, userFactorLookupPrefix) {
				return nil, errStoreIO
			}
			return next()
		}
		if _, err := f.redeem(inv.Token, "first"); err != nil {
			t.Fatalf("redemption: %v", err)
		}
		for _, op := range factorOps(f.tap.log()) {
			if op.verb == verbGet && strings.HasPrefix(op.keys[0], userFactorLookupPrefix) {
				t.Errorf("read %s", op.keys[0])
			}
		}
		f.requireActivatedWith(t, inv.UserID, "first")
	})

	t.Run("no read after the token is spent", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		spent := func() int {
			return slices.IndexFunc(f.tap.log(), func(o tappedOp) bool { return o.store == tapInvites && o.writes() })
		}
		f.tap.get = func(_ context.Context, _ string, next func() ([]byte, error)) ([]byte, error) {
			if spent() >= 0 {
				return nil, errStoreIO
			}
			return next()
		}
		f.tap.list = func(_ context.Context, _ string, next func() ([]string, error)) ([]string, error) {
			if spent() >= 0 {
				return nil, errStoreIO
			}
			return next()
		}
		if _, err := f.redeem(inv.Token, "first"); err != nil {
			t.Fatalf("redemption: %v", err)
		}
		f.requireActivatedWith(t, inv.UserID, "first")
		log, at := f.tap.log(), spent()
		if at < 0 {
			t.Fatal("the redemption never wrote to the invitation store")
		}
		if after := factorOps(log[at:]); len(after) != 1 || after[0].verb != verbBatch || !after[0].writes() {
			t.Errorf("after the token was spent the factor store was asked %+v, want one writing batch", after)
		}
		for _, op := range factorOps(log[:at]) {
			if op.writes() {
				t.Errorf("wrote %v before the token was spent", op.keys)
			}
		}
	})

	t.Run("credential already registered", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		if err := f.direct.Add(context.Background(), 4242, &auth.AuthFactor{ID: "theirs", Type: passkey.Type, Credential: passkey.Credential}); err != nil {
			t.Fatal(err)
		}
		before := dumpStore(t, f.base)
		_, err := f.redeem(inv.Token, "first")
		assertInvalidInvitation(t, err, "registered credential")
		requireUnchanged(t, f.base, before)
		if _, err := f.redeem(inv.Token, "second"); err != nil {
			t.Fatalf("the same token with a free credential: %v", err)
		}
	})
}

// unknownWindow bounds the read-back in a test whose outcome stays unknown.
const unknownWindow = 40 * time.Millisecond

// requireUnknown fails unless err is a *user.CommitOutcomeUnknownError for
// userID that wraps cause.
func requireUnknown(t *testing.T, err error, userID uint64, cause error) {
	t.Helper()
	var unknown *user.CommitOutcomeUnknownError
	if !errors.As(err, &unknown) || unknown.ID != userID || !errors.Is(err, cause) {
		t.Fatalf("err = %v (%T), want *user.CommitOutcomeUnknownError of %d wrapping %v", err, err, userID, cause)
	}
}

// opsAfterCommit returns what the redemption asked its stores after the batch
// that writes key.
func (f *redemptionFixture) opsAfterCommit(t *testing.T, key string) []tappedOp {
	t.Helper()
	log := f.tap.log()
	at := slices.IndexFunc(log, func(o tappedOp) bool { return o.verb == verbBatch && slices.Contains(o.keys, key) })
	if at < 0 {
		t.Fatal("no batch wrote the account")
	}
	return log[at+1:]
}

// The one batch of a redemption is committed or it is not, and the reply can
// be lost either way. The redeemer is told which when the store can show it,
// and that it is unknown when it cannot.
func TestRedeemInvitationWithFactor_LostCommitResponse(t *testing.T) {
	type commit = func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error)

	// The batch landed and the read-back shows it.
	seen := map[string]func(f *redemptionFixture, cancel func(), userID uint64) commit{
		"applied, reply lost": func(*redemptionFixture, func(), uint64) commit {
			return func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := next(ctx)
				return false, errors.Join(errStoreIO, err)
			}
		},
		"applied, caller gone": func(_ *redemptionFixture, cancel func(), _ uint64) commit {
			return func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := next(ctx)
				cancel()
				return false, errors.Join(context.Canceled, err)
			}
		},
		"applied, account changed since": func(f *redemptionFixture, _ func(), userID uint64) commit {
			return func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := next(ctx)
				_, uerr := f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: userID, Name: "Alice"})
				return false, errors.Join(errStoreIO, err, uerr)
			}
		},
		"applied, readable later": func(f *redemptionFixture, _ func(), _ uint64) commit {
			return func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := next(ctx)
				stale := 2
				f.tap.get = func(_ context.Context, key string, read func() ([]byte, error)) ([]byte, error) {
					if key == primaryKey("first") && stale > 0 {
						stale--
						return nil, nil
					}
					return read()
				}
				return false, errors.Join(errStoreIO, err)
			}
		},
	}
	for name, act := range seen {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f.onCommit(f.accountKey(t, inv.UserID), act(f, cancel, inv.UserID))

			got, err := redeemWith(ctx, f.redeemer, inv.Token, enrolling(invitedPasskey("first")))
			if err != nil {
				t.Fatalf("redemption: %v", err)
			}
			if got.Factor.ID != "first" || got.FactorSetVersion != 1 {
				t.Errorf("redeemed = %+v", got)
			}
			f.requireActivatedWith(t, inv.UserID, "first")
			f.requireTrail(t, trailActivated...)
			if _, _, err := f.invites.Reissue(context.Background(), strconv.FormatUint(inv.UserID, 10), "acme", time.Hour); !errors.Is(err, invite.ErrUserActive) {
				t.Errorf("Reissue = %v, want invite.ErrUserActive", err)
			}
			_, err = f.redeem(inv.Token, "second")
			assertInvalidInvitation(t, err, "the spent token")
		})
	}

	// The batch did not land and nothing proves it.
	dropped := errors.Join(&ProposeError{Err: errStoreIO})
	drop := func(context.Context, func(context.Context) (bool, error)) (bool, error) { return false, dropped }
	unreadable := func(f *redemptionFixture) {
		f.tap.get = func(context.Context, string, func() ([]byte, error)) ([]byte, error) { return nil, errStoreIO }
	}
	for name, tc := range map[string]struct {
		act      func(f *redemptionFixture, userID uint64) commit
		rewrites bool
	}{
		"dropped": {act: func(*redemptionFixture, uint64) commit { return drop }},
		"dropped, account changed since": {rewrites: true, act: func(f *redemptionFixture, userID uint64) commit {
			return func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := f.users.UpdateUser(f.admin("acme"), &user.UpdateUserRequest{ID: userID, Name: "Alice"})
				return false, errors.Join(dropped, err)
			}
		}},
		"dropped, unreadable": {act: func(f *redemptionFixture, _ uint64) commit {
			return func(context.Context, func(context.Context) (bool, error)) (bool, error) {
				unreadable(f)
				return false, dropped
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			f.factors.reconcileWindow = unknownWindow
			inv := f.invite(t, "alice")
			key := f.accountKey(t, inv.UserID)
			before, _ := f.base.Get(context.Background(), key)
			f.onCommit(key, tc.act(f, inv.UserID))

			_, err := f.redeem(inv.Token, "first")
			requireUnknown(t, err, inv.UserID, errStoreIO)
			after, err := f.base.Get(context.Background(), key)
			if err != nil || bytes.Equal(before, after) == tc.rewrites {
				t.Errorf("account = %q, %v; was %q", after, err, before)
			}
			f.requirePending(t, inv.UserID)
			requireNoFactorKeys(t, f.base)
			f.requireTrail(t, trailGated...)
			f.tap.heal()
			f.requireReinvitable(t, inv, "second")
		})
	}

	t.Run("applied, unreadable", func(t *testing.T) {
		f := newRedemptionFixture(t)
		f.factors.reconcileWindow = unknownWindow
		inv := f.invite(t, "alice")
		f.onCommit(f.accountKey(t, inv.UserID), func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
			_, err := next(ctx)
			unreadable(f)
			return false, errors.Join(errStoreIO, err)
		})
		_, err := f.redeem(inv.Token, "first")
		requireUnknown(t, err, inv.UserID, errStoreIO)
		f.requireActivatedWith(t, inv.UserID, "first")
		f.requireTrail(t, trailGated...)
	})

	// The store says itself that it wrote nothing.
	notLeader := &NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "leader.test:4433"}
	for name, cause := range map[string]error{"refused, fault": errStoreIO, "refused, not leader": notLeader} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			key := f.accountKey(t, inv.UserID)
			before, _ := f.base.Get(context.Background(), key)
			f.onCommit(key, func(context.Context, func(context.Context) (bool, error)) (bool, error) {
				return false, &kvstore.NotAppliedError{Err: cause}
			})
			_, err := f.redeem(inv.Token, "first")
			var unknown *user.CommitOutcomeUnknownError
			if !errors.Is(err, kvstore.ErrNotApplied) || !errors.Is(err, cause) || errors.As(err, &unknown) {
				t.Fatalf("err = %v (%T), want the store's refusal", err, err)
			}
			var nle *NotLeaderError
			if cause == error(notLeader) && (!errors.As(err, &nle) || nle.LeaderAddress != notLeader.LeaderAddress) {
				t.Errorf("err = %v does not name the leader", err)
			}
			if ops := factorOps(f.opsAfterCommit(t, key)); len(ops) != 0 {
				t.Errorf("after the refusal the factor store was asked %+v", ops)
			}
			if after, err := f.base.Get(context.Background(), key); err != nil || !bytes.Equal(before, after) {
				t.Errorf("account = %q, %v; was %q", after, err, before)
			}
			requireNoFactorKeys(t, f.base)
			f.requireTrail(t, trailFailed...)
			f.tap.heal()
			f.requireReinvitable(t, inv, "second")
		})
	}

	// The proposal sits in the log of a leader that stepped down, and is
	// applied or refused after the redeemer has its answer.
	for _, reinvited := range []bool{false, true} {
		t.Run(fmt.Sprintf("applied after the window, re-invited %t", reinvited), func(t *testing.T) {
			f := newRedemptionFixture(t)
			f.factors.reconcileWindow = unknownWindow
			inv := f.invite(t, "alice")
			var release func(context.Context) (bool, error)
			f.onCommit(f.accountKey(t, inv.UserID), func(_ context.Context, next func(context.Context) (bool, error)) (bool, error) {
				release = next
				return false, &ProposeError{Err: maybeAppliedNotLeader()}
			})
			_, err := f.redeem(inv.Token, "first")
			var unknown *user.CommitOutcomeUnknownError
			var nle *NotLeaderError
			if !errors.As(err, &unknown) || errors.As(err, &nle) {
				t.Fatalf("err = %v (%T), want *user.CommitOutcomeUnknownError", err, err)
			}
			f.requirePending(t, inv.UserID)
			requireNoFactorKeys(t, f.base)
			f.requireTrail(t, trailGated...)
			f.tap.heal()

			if reinvited {
				f.requireReinvitable(t, inv, "second")
				if applied, err := release(context.Background()); applied || err != nil {
					t.Fatalf("the late batch answered %t, %v; want not applied", applied, err)
				}
				f.requireActivatedWith(t, inv.UserID, "second")
				f.requireNoTraceOf(t, &auth.AuthFactor{
					ID: "first", UserID: inv.UserID, Type: auth.AuthFactorFIDO2,
					Credential: invitedPasskey("first").Credential, SPKICredential: invitedPasskey("first").SPKICredential,
				})
				return
			}
			if applied, err := release(context.Background()); !applied || err != nil {
				t.Fatalf("the late batch answered %t, %v; want applied", applied, err)
			}
			f.requireActivatedWith(t, inv.UserID, "first")
			var active *InvitationAccountActiveError
			if _, err := f.svc.InviteUser(f.admin("acme"), &InviteUserRequest{TenantID: "acme", Username: "alice"}); !errors.As(err, &active) {
				t.Errorf("re-invite = %v, want *InvitationAccountActiveError", err)
			}
			_, err = f.redeem(inv.Token, "second")
			assertInvalidInvitation(t, err, "the spent token")
		})
	}

	// The batch landed and another node changed the witness before the first
	// read. That proves nothing either way, and nothing is undone.
	ctx := context.Background()
	for name, tc := range map[string]struct {
		change func(*userAuthFactorService) error
		check  func(*auth.AuthFactor) bool
		stays  bool
	}{
		"applied, factor relabelled": {stays: true,
			change: func(s *userAuthFactorService) error { return s.Relabel(ctx, "first", "renamed") },
			check:  func(f *auth.AuthFactor) bool { return f != nil && f.Label == "renamed" }},
		"applied, factor used": {stays: true,
			change: func(s *userAuthFactorService) error { return s.MarkUsed(ctx, "first", time.Unix(1, 0)) },
			check:  func(f *auth.AuthFactor) bool { return f != nil && f.LastUsedAt != nil }},
		"applied, factor revoked": {
			change: func(s *userAuthFactorService) error { return s.Remove(ctx, "first", true) },
			check:  func(f *auth.AuthFactor) bool { return f != nil && f.RevokedAt != nil }},
		"applied, factor deleted": {
			change: func(s *userAuthFactorService) error { return s.Delete(ctx, "first", true) },
			check:  func(f *auth.AuthFactor) bool { return f == nil }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			f.factors.reconcileWindow = unknownWindow
			inv := f.invite(t, "alice")
			key := f.accountKey(t, inv.UserID)
			var left map[string][]byte
			f.onCommit(key, func(ctx context.Context, next func(context.Context) (bool, error)) (bool, error) {
				_, err := next(ctx)
				err = errors.Join(errStoreIO, err, tc.change(f.direct))
				left = dumpStore(t, f.base)
				return false, err
			})
			_, err := f.redeem(inv.Token, "first")
			requireUnknown(t, err, inv.UserID, errStoreIO)
			requireUnchanged(t, f.base, left)
			for _, op := range f.opsAfterCommit(t, key) {
				if op.verb != verbGet || op.store != tapFactors || op.keys[0] != primaryKey("first") {
					t.Errorf("after the batch the redemption asked %+v, want only reads of the factor", op)
				}
			}
			factor, err := f.direct.Get(ctx, "first")
			if err != nil && !errors.Is(err, auth.ErrFactorNotFound) {
				t.Fatal(err)
			}
			if !tc.check(factor) {
				t.Errorf("factor = %+v", factor)
			}
			switch u := f.account(t, "acme", inv.UserID); {
			case u.Lifecycle == user.LifecyclePending:
				t.Error("the account is pending again")
			case tc.stays && u.Lifecycle != user.LifecycleActive:
				t.Errorf("account is %s, want active", u.Lifecycle)
			}
			f.requireTrail(t, trailGated...)
		})
	}
}

// The passkey is recorded by the rule of the attested path: with the values
// its login needs and with what the ceremony proved, and with nothing else
// from the server's own namespaces.
func TestRedeemInvitationWithFactor_RecordsThroughAttestedPath(t *testing.T) {
	t.Run("recorded", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		if _, err := f.redeem(inv.Token, "first"); err != nil {
			t.Fatalf("redemption: %v", err)
		}
		f.requireActivatedWith(t, inv.UserID, "first")

		bob := f.invite(t, "bob")
		var reserved *auth.ReservedMetadataKeyError
		if _, err := f.direct.AddConditional(context.Background(), bob.UserID, invitedPasskey("second"), auth.FactorAddCondition{NoActiveOfType: true}); !errors.As(err, &reserved) {
			t.Errorf("AddConditional of the same record: %v, want *auth.ReservedMetadataKeyError", err)
		}
	})

	t.Run("id generated and the enroller's record untouched", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		proved := invitedPasskey("")
		proved.UserID = 999
		got, err := redeemWith(context.Background(), f.redeemer, inv.Token, enrolling(proved))
		if err != nil {
			t.Fatalf("redemption: %v", err)
		}
		if got.Factor.ID == "" || got.Factor.UserID != inv.UserID {
			t.Errorf("factor = %+v", got.Factor)
		}
		if _, stamped := proved.Metadata[auth.MetadataAttestLevel]; stamped || proved.UserID != 999 || proved.ID != "" || proved.CreatedBy != "" {
			t.Errorf("the enroller's record was changed: %+v", proved)
		}
	})

	with := func(key, value string) *auth.AuthFactor {
		factor := invitedPasskey("first")
		factor.Metadata[key] = value
		return factor
	}
	noLevel := auth.VerifiedAttestation{}
	for name, tc := range map[string]struct {
		factor      *auth.AuthFactor
		attestation auth.VerifiedAttestation
		want        error
	}{
		"attestation key":         {with(auth.MetadataAttestLevel, "hardware"), provedAttestation, auth.ErrReservedMetadata},
		"unknown passkey key":     {with(auth.PasskeyMetadataPrefix+"color", "red"), provedAttestation, auth.ErrReservedMetadata},
		"malformed passkey value": {with(auth.MetadataPasskeyFlags, "0x45"), provedAttestation, auth.ErrInvalidFactor},
		"no attestation":          {invitedPasskey("first"), noLevel, auth.ErrInvalidAttestation},
		"no credential":           {&auth.AuthFactor{ID: "first", Type: auth.AuthFactorFIDO2}, provedAttestation, auth.ErrInvalidFactor},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			_, err := redeemWith(context.Background(), f.redeemer, inv.Token,
				func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
					return tc.factor, tc.attestation, nil
				})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			f.requireRedeemable(t, inv)
			f.requireTrail(t, trailFailed...)
			if _, err := f.redeem(inv.Token, "first"); err != nil {
				t.Fatalf("the same token with a sound record: %v", err)
			}
		})
	}
}

// legacyRedemption is a redeemer whose factor service still has records to
// migrate out of the untenanted keyspace.
type legacyRedemption struct {
	*factorTenantHarness
	legacy   *countedLegacyStore
	users    user.UserServicer
	invites  *invite.TenantStore
	redeemer *InvitationService
	audit    *audit.RingBuffer
}

// countedLegacyStore counts the migration's calls and can fail its listing.
type countedLegacyStore struct {
	*failingLegacyStore
	calls atomic.Int64
}

func (s *countedLegacyStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.calls.Add(1)
	return s.failingLegacyStore.List(ctx, prefix)
}

func (s *countedLegacyStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.calls.Add(1)
	return s.failingLegacyStore.Get(ctx, key)
}

func (s *countedLegacyStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	s.calls.Add(1)
	return s.failingLegacyStore.Scan(ctx, prefix, fn)
}

func newLegacyRedemption(t *testing.T) *legacyRedemption {
	t.Helper()
	h := &legacyRedemption{factorTenantHarness: newFactorTenantHarness(t, "acme"), audit: audit.NewRingBuffer(64)}
	h.legacy = &countedLegacyStore{failingLegacyStore: &failingLegacyStore{KVStore: h.shared}}
	factors, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
		Resolver: h.res, LegacyStore: h.legacy, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("factors: %v", err)
	}
	h.svc = factors
	if h.users, err = user.NewRoutingService(h.res, dao.NewAtomicIncrementGenerator(1)); err != nil {
		t.Fatalf("users: %v", err)
	}
	if h.invites, err = invite.NewTenantStore(h.res); err != nil {
		t.Fatalf("invites: %v", err)
	}
	h.redeemer = h.redeemerWith(h.audit)
	return h
}

func (h *legacyRedemption) redeemerWith(sink audit.AuditLogger) *InvitationService {
	return NewInvitationService(InvitationDeps{
		Invitations: h.invites,
		Users:       h.users.(InvitationUsers),
		Activation:  h.users.(user.PendingActivationPreparer),
		Factors:     h.svc.(InvitationFactors),
		TTL:         time.Hour,
		AuditLogger: sink,
		Tenants:     h.tenants,
	})
}

// invited creates a pending account with roles and an invitation for it.
func (h *legacyRedemption) invited(t *testing.T, username string, opts ...invite.CreateOption) (userID uint64, token string) {
	t.Helper()
	u, err := h.users.CreateUser(ctxFor("acme"), &user.CreateUserRequest{Username: username, TenantID: "acme", Pending: true, WithoutEmailLoginKey: true})
	if err != nil {
		t.Fatalf("CreateUser(%s): %v", username, err)
	}
	token, _, err = h.invites.Create(context.Background(), strconv.FormatUint(u.ID, 10), "acme", time.Hour, opts...)
	if err != nil {
		t.Fatalf("invite %s: %v", username, err)
	}
	return u.ID, token
}

// requireRedeemable fails unless the token is unspent and its account pending.
func (h *legacyRedemption) requireRedeemable(t *testing.T, userID uint64, token string) {
	t.Helper()
	if _, err := h.invites.Lookup(context.Background(), "acme", token); err != nil {
		t.Errorf("the token is spent: %v", err)
	}
	if u, err := h.users.GetUser(ctxFor("acme"), userID); err != nil || u.Lifecycle != user.LifecyclePending {
		t.Errorf("account = %+v, %v; want it pending", u, err)
	}
}

func legacyPasskey(id string, userID uint64) *auth.AuthFactor {
	return &auth.AuthFactor{ID: id, UserID: userID, Type: auth.AuthFactorFIDO2, Credential: invitedPasskey(id).Credential, RegisteredAt: time.Unix(1, 0)}
}

// A record not yet migrated can hold the candidate's credential or a passkey
// of the account. The redemption migrates before it decides, and only once
// its caller has proved a passkey.
func TestRedeemInvitationWithFactor_UnmigratedLegacyFactors(t *testing.T) {
	t.Run("a refusal before the proof does not migrate", func(t *testing.T) {
		h := newLegacyRedemption(t)
		owner, token := h.invited(t, "alice")
		_, pinned := h.invited(t, "pinned", invite.WithKeyPin(strings.Repeat("A", 43)))
		activeID, active := h.invited(t, "active")
		if _, err := h.users.(user.PendingActivator).ActivatePending(ctxFor("acme"), activeID); err != nil {
			t.Fatalf("ActivatePending: %v", err)
		}
		writeLegacyFactor(t, h.shared, legacyPasskey("old", owner))
		before := dumpStore(t, h.shared)

		refusing := h.redeemerWith(&refusingLogger{})
		failing := func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
			return nil, auth.VerifiedAttestation{}, errStoreIO
		}
		sound := enrolling(invitedPasskey("first"))
		for name, call := range map[string]func() error{
			"unknown token": func() error { _, err := redeemWith(context.Background(), h.redeemer, "nope", sound); return err },
			"pinned":        func() error { _, err := redeemWith(context.Background(), h.redeemer, pinned, sound); return err },
			"active":        func() error { _, err := redeemWith(context.Background(), h.redeemer, active, sound); return err },
			"failing proof": func() error { _, err := redeemWith(context.Background(), h.redeemer, token, failing); return err },
			"audit gate":    func() error { _, err := redeemWith(context.Background(), refusing, token, sound); return err },
		} {
			if err := call(); err == nil {
				t.Errorf("%s: not refused", name)
			}
		}
		if _, err := h.redeemer.PrepareInvitationFactor(context.Background(), &PrepareInvitationFactorRequest{TenantID: "acme", Token: token, Type: auth.AuthFactorFIDO2}); err != nil {
			t.Errorf("PrepareInvitationFactor: %v", err)
		}
		requireUnchanged(t, h.shared, before)
		if n := h.legacy.calls.Load(); n != 0 {
			t.Errorf("the legacy store was called %d times", n)
		}
	})

	for name, tc := range map[string]struct {
		legacy func(invited uint64) *auth.AuthFactor
		theirs bool
	}{
		"the credential is another user's": {theirs: true, legacy: func(uint64) *auth.AuthFactor { return legacyPasskey("first", 900) }},
		"the account has a passkey":        {legacy: func(invited uint64) *auth.AuthFactor { return legacyPasskey("old", invited) }},
	} {
		t.Run(name, func(t *testing.T) {
			h := newLegacyRedemption(t)
			userID, token := h.invited(t, "alice")
			claimUser(t, ownersFor(t, h.factorTenantHarness), 900, "acme")
			old := tc.legacy(userID)
			writeLegacyFactor(t, h.shared, old)

			_, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first")))
			assertInvalidInvitation(t, err, name)
			h.requireRedeemable(t, userID, token)
			if n := flatKeyCount(t, h.shared); n != 0 {
				t.Errorf("%d legacy keys were not migrated", n)
			}
			if got, err := h.svc.Get(ctxFor("acme"), old.ID); err != nil || got.UserID != old.UserID {
				t.Errorf("the migrated record = %+v, %v", got, err)
			}
			if tc.theirs {
				if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("second"))); err != nil {
					t.Errorf("the same token with a free credential: %v", err)
				}
			}
		})
	}

	t.Run("an owning tenant is unreachable", func(t *testing.T) {
		h := newLegacyRedemption(t)
		userID, token := h.invited(t, "alice")
		sealed := sealedTenant(t, h.factorTenantHarness, "sealedco")
		legacyClaimUser(t, h.factorTenantHarness, 900, sealed)
		writeLegacyFactor(t, h.shared, legacyPasskey("theirs", 900))

		var refused *FactorMigrationRefusedError
		if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first"))); !errors.As(err, &refused) || !refused.Transient() {
			t.Fatalf("err = %v, want a transient *FactorMigrationRefusedError", err)
		}
		h.requireRedeemable(t, userID, token)

		h.tenants.(tenant.IsolationChangeWiring).SetTenantDataProbe(noTenantData{})
		prefix := tenant.IsolationPrefix
		if _, err := h.tenants.UpdateTenant(context.Background(), sealed, tenant.TenantPatch{IsolationType: prefix}); err != nil {
			t.Fatalf("UpdateTenant: %v", err)
		}
		if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first"))); err != nil {
			t.Fatalf("the same token once the tenant is reachable: %v", err)
		}
	})

	t.Run("the legacy store fails", func(t *testing.T) {
		h := newLegacyRedemption(t)
		userID, token := h.invited(t, "alice")
		h.legacy.failures.Store(1)
		if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first"))); !errors.Is(err, ErrNoLeaderForTest) {
			t.Fatalf("err = %v, want the store's", err)
		}
		h.requireRedeemable(t, userID, token)
		if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first"))); err != nil {
			t.Fatalf("the failure was remembered: %v", err)
		}
	})

	t.Run("migrates once", func(t *testing.T) {
		h := newLegacyRedemption(t)
		_, token := h.invited(t, "alice")
		claimUser(t, ownersFor(t, h.factorTenantHarness), 900, "acme")
		writeLegacyFactor(t, h.shared, legacyPasskey("theirs", 900))
		if _, err := redeemWith(context.Background(), h.redeemer, token, enrolling(invitedPasskey("first"))); err != nil {
			t.Fatalf("redemption: %v", err)
		}
		if n := flatKeyCount(t, h.shared); n != 0 {
			t.Errorf("%d legacy keys were not migrated", n)
		}
		ran := h.legacy.calls.Load()
		if ran == 0 {
			t.Fatal("the migration never ran")
		}
		_, second := h.invited(t, "bob")
		if _, err := redeemWith(context.Background(), h.redeemer, second, enrolling(invitedPasskey("second"))); err != nil {
			t.Fatalf("second redemption: %v", err)
		}
		if n := h.legacy.calls.Load(); n != ran {
			t.Errorf("the second redemption called the legacy store %d times", n-ran)
		}
	})
}

// A re-invitation and a redemption of the same account never both win: the
// account is activated by one passkey, or it is pending and the newest token
// redeems.
func TestRedeemInvitationWithFactor_ReinviteRace(t *testing.T) {
	f := newRedemptionFixture(t)
	activated := 0
	for i := range inviteRaceRounds {
		name := fmt.Sprintf("user%d", i)
		inv := f.invite(t, name)
		var again *Invitation
		var inviteErr, redeemErr error
		race(
			func() {
				again, inviteErr = f.svc.InviteUser(f.admin("acme"), &InviteUserRequest{TenantID: "acme", Username: name})
			},
			func() { _, redeemErr = f.redeem(inv.Token, "a"+name) },
		)
		var active *InvitationAccountActiveError
		if inviteErr != nil && !errors.Is(inviteErr, invite.ErrReissueConflict) && !errors.As(inviteErr, &active) {
			t.Fatalf("round %d: re-invite: %v (%T)", i, inviteErr, inviteErr)
		}
		if redeemErr != nil {
			assertInvalidInvitation(t, redeemErr, "round "+strconv.Itoa(i))
		}

		newest := inv
		if again != nil {
			newest = again
		}
		if f.account(t, "acme", inv.UserID).Lifecycle == user.LifecycleActive {
			activated++
			if redeemErr != nil {
				t.Fatalf("round %d: active, but the redemption failed: %v", i, redeemErr)
			}
			f.requireActivatedWith(t, inv.UserID, "a"+name)
			_, err := f.redeem(newest.Token, "b"+name)
			assertInvalidInvitation(t, err, "a token of the active account")
			continue
		}
		if redeemErr == nil {
			t.Fatalf("round %d: the redemption succeeded and the account is pending", i)
		}
		if held, err := f.direct.ListStrict(context.Background(), inv.UserID); err != nil || len(held) != 0 {
			t.Fatalf("round %d: pending with %d factors (%v)", i, len(held), err)
		}
		if _, err := f.redeem(newest.Token, "b"+name); err != nil {
			t.Fatalf("round %d: pending, and the newest token does not redeem: %v", i, err)
		}
	}
	t.Logf("%d of %d redemptions came first", activated, inviteRaceRounds)
}

// Every refusal is the one its step names, and none before the commit spends
// the token.
func TestRedeemInvitationWithFactor_Refusals(t *testing.T) {
	ctx := context.Background()
	begin := func(svc *InvitationService, tenantID, token string) error {
		_, err := svc.PrepareInvitationFactor(ctx, &PrepareInvitationFactorRequest{TenantID: tenantID, Token: token, Type: auth.AuthFactorFIDO2})
		return err
	}
	// redeem reports the error and whether Enrol was called.
	redeem := func(svc *InvitationService, tenantID, token string) (called bool, err error) {
		_, err = svc.RedeemInvitationWithFactor(ctx, &RedeemInvitationFactorRequest{TenantID: tenantID, Token: token,
			Enrol: func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
				called = true
				return invitedPasskey("first"), provedAttestation, nil
			}})
		return called, err
	}

	t.Run("begin", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		before := dumpStore(t, f.base)
		subject, err := f.redeemer.PrepareInvitationFactor(ctx, &PrepareInvitationFactorRequest{TenantID: "acme", Token: inv.Token, Type: auth.AuthFactorFIDO2})
		if err != nil {
			t.Fatalf("PrepareInvitationFactor: %v", err)
		}
		if want := (InvitationFactorSubject{InvitationID: strconv.FormatUint(inv.ID, 10), UserID: inv.UserID, Username: "alice"}); *subject != want {
			t.Errorf("subject = %+v, want %+v", *subject, want)
		}
		for _, factorType := range []auth.AuthFactorType{"", auth.AuthFactorMTLS, auth.AuthFactorPIV, "retina"} {
			var unsupported *auth.FactorTypeUnsupportedError
			if _, err := f.redeemer.PrepareInvitationFactor(ctx, &PrepareInvitationFactorRequest{TenantID: "acme", Token: inv.Token, Type: factorType}); !errors.As(err, &unsupported) {
				t.Errorf("type %q: err = %v, want *auth.FactorTypeUnsupportedError", factorType, err)
			}
		}
		requireUnchanged(t, f.base, before)
		if ops := factorOps(f.tap.log()); len(ops) != 0 {
			t.Errorf("begin asked the factor store %+v", ops)
		}
		f.requireTrail(t)
	})

	t.Run("not configured", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		for name, without := range map[string]func(*InvitationDeps){
			"factors":     func(d *InvitationDeps) { d.Factors = nil },
			"activation":  func(d *InvitationDeps) { d.Activation = nil },
			"tenants":     func(d *InvitationDeps) { d.Tenants = nil },
			"invitations": func(d *InvitationDeps) { d.Invitations = nil },
		} {
			deps := f.deps(t, f.factors)
			without(&deps)
			svc := NewInvitationService(deps)
			var missing *CertEnrollmentNotConfiguredError
			if err := begin(svc, "acme", inv.Token); !errors.As(err, &missing) {
				t.Errorf("begin without %s: %v", name, err)
			}
			if called, err := redeem(svc, "acme", inv.Token); called || !errors.As(err, &missing) {
				t.Errorf("redeem without %s: %v (Enrol called: %t)", name, err, called)
			}
		}
		f.requireRedeemable(t, inv)
	})

	t.Run("request", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		var field *InvitationFieldError
		_, nilBegin := f.redeemer.PrepareInvitationFactor(ctx, nil)
		_, nilRedeem := f.redeemer.RedeemInvitationWithFactor(ctx, nil)
		_, noTenant := redeem(f.redeemer, "", inv.Token)
		_, noToken := redeem(f.redeemer, "acme", "")
		_, noEnrol := redeemWith(ctx, f.redeemer, inv.Token, nil)
		for name, err := range map[string]error{
			"nil begin": nilBegin, "nil redeem": nilRedeem, "no tenant": noTenant, "no token": noToken, "no Enrol": noEnrol,
			"begin, no tenant": begin(f.redeemer, "", inv.Token), "begin, no token": begin(f.redeemer, "acme", ""),
		} {
			if !errors.As(err, &field) {
				t.Errorf("%s: err = %v, want *InvitationFieldError", name, err)
			}
		}
		if ops := f.tap.log(); len(ops) != 0 {
			t.Errorf("a malformed request reached a store: %+v", ops)
		}
	})

	// The token and the account. Every one is the opaque answer, at both
	// steps, and never reaches the host's verifier.
	pending := func(f *redemptionFixture, t *testing.T, username string, roles ...string) *user.User {
		u, err := f.users.CreateUser(f.admin("acme"), &user.CreateUserRequest{Username: username, TenantID: "acme", Pending: true, WithoutEmailLoginKey: true, RoleIDs: roles})
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		return u
	}
	for name, tc := range map[string]struct {
		token  func(*redemptionFixture, *testing.T) (tenantID, token string)
		unused bool // the token names no usable invitation
	}{
		"unknown token": {unused: true, token: func(*redemptionFixture, *testing.T) (string, string) { return "acme", "nope" }},
		"unknown tenant": {unused: true, token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "globex", f.invite(t, "alice").Token
		}},
		"malformed tenant": {unused: true, token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "../acme", f.invite(t, "alice").Token
		}},
		"another tenant": {unused: true, token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "beta", f.invite(t, "alice").Token
		}},
		"superseded token": {unused: true, token: func(f *redemptionFixture, t *testing.T) (string, string) {
			first := f.invite(t, "alice")
			if _, err := f.svc.InviteUser(f.admin("acme"), &InviteUserRequest{TenantID: "acme", Username: "alice"}); err != nil {
				t.Fatal(err)
			}
			return "acme", first.Token
		}},
		"expired token": {unused: true, token: func(f *redemptionFixture, t *testing.T) (string, string) {
			token, _, err := f.invites.Create(ctx, strconv.FormatUint(pending(f, t, "alice").ID, 10), "acme", time.Nanosecond)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond)
			return "acme", token
		}},
		"pinned invitation": {token: func(f *redemptionFixture, t *testing.T) (string, string) {
			inv, err := f.svc.InviteUser(f.admin("acme"), &InviteUserRequest{TenantID: "acme", Username: "alice", KeyPinFingerprint: pinOf(t, newOwnCSR(t))})
			if err != nil {
				t.Fatal(err)
			}
			return "acme", inv.Token
		}},
		"no such account": {token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "acme", f.issueDirectly(t, "acme", 987654)
		}},
		"active account": {token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "acme", f.issueDirectly(t, "acme", createTestAccount(t, f.users, "acme", "bob").ID)
		}},
		"security officer": {token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "acme", f.issueDirectly(t, "acme", pending(f, t, "so", f.ids["acme"][role.RoleNameSO]).ID)
		}},
		"owner": {token: func(f *redemptionFixture, t *testing.T) (string, string) {
			return "acme", f.issueDirectly(t, "acme", pending(f, t, "owner", f.ids["acme"][role.RoleNameOwner]).ID)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			tenantID, token := tc.token(f, t)
			before := dumpStore(t, f.base)
			assertInvalidInvitation(t, begin(f.redeemer, tenantID, token), "begin")
			called, err := redeem(f.redeemer, tenantID, token)
			assertInvalidInvitation(t, err, "redeem")
			if called {
				t.Error("Enrol was called")
			}
			requireUnchanged(t, f.base, before)
			if _, err := f.invites.Lookup(ctx, tenantID, token); !tc.unused && err != nil {
				t.Errorf("the token is spent: %v", err)
			}
			if ops := factorOps(f.tap.log()); len(ops) != 0 {
				t.Errorf("the factor store was asked %+v", ops)
			}
			f.requireTrail(t)
		})
	}

	// The proof, the gate and the factor store.
	enrolReturns := func(factor *auth.AuthFactor, err error) func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
		return func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
			return factor, provedAttestation, err
		}
	}
	for name, tc := range map[string]struct {
		enrol func(context.Context, InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error)
		given func(*redemptionFixture, uint64) error
		trail []string
	}{
		"proof fails":            {enrol: enrolReturns(invitedPasskey("first"), errStoreIO)},
		"no factor proved":       {enrol: enrolReturns(nil, nil)},
		"another type is proved": {enrol: enrolReturns(mtlsFactor("first", 1, []byte("cert")), nil)},
		"the account holds a passkey": {enrol: enrolling(invitedPasskey("first")), trail: trailFailed,
			given: func(f *redemptionFixture, userID uint64) error {
				return f.direct.Add(ctx, userID, &auth.AuthFactor{ID: "held", Type: auth.AuthFactorFIDO2, Credential: []byte("held")})
			}},
		"the account is being deleted": {enrol: enrolling(invitedPasskey("first")), trail: trailFailed,
			given: func(f *redemptionFixture, userID uint64) error { _, err := f.direct.Purge(ctx, userID); return err }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRedemptionFixture(t)
			inv := f.invite(t, "alice")
			if tc.given != nil {
				if err := tc.given(f, inv.UserID); err != nil {
					t.Fatal(err)
				}
			}
			before := dumpStore(t, f.base)
			_, err := redeemWith(ctx, f.redeemer, inv.Token, tc.enrol)
			assertInvalidInvitation(t, err, name)
			requireUnchanged(t, f.base, before)
			f.requireTrail(t, tc.trail...)
		})
	}

	t.Run("audit gate", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		deps := f.deps(t, f.factors)
		deps.AuditLogger = &refusingLogger{}
		var gate *audit.GateError
		if called, err := redeem(NewInvitationService(deps), "acme", inv.Token); !called || !errors.As(err, &gate) {
			t.Fatalf("err = %v (Enrol called: %t), want *audit.GateError", err, called)
		}
		f.requireRedeemable(t, inv)
		if ops := factorOps(f.tap.log()); len(ops) != 0 {
			t.Errorf("the factor store was asked %+v", ops)
		}
	})

	// A storage fault is itself, not a statement about the token.
	t.Run("store faults", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		fault := &invite.StoreError{Op: "test", Cause: errStoreIO}
		withInvites := func(store InvitationStore) *InvitationService {
			deps := f.deps(t, f.factors)
			deps.Invitations = store
			return NewInvitationService(deps)
		}
		lookup := withInvites(faultyInvitations{InvitationStore: f.invites, lookup: fault})
		if err := begin(lookup, "acme", inv.Token); !errors.Is(err, errStoreIO) {
			t.Errorf("begin: err = %v, want the store's", err)
		}
		if called, err := redeem(lookup, "acme", inv.Token); called || !errors.Is(err, errStoreIO) {
			t.Errorf("lookup: err = %v (Enrol called: %t), want the store's", err, called)
		}
		if _, err := redeem(withInvites(faultyInvitations{InvitationStore: f.invites, redeem: fault}), "acme", inv.Token); !errors.Is(err, errStoreIO) {
			t.Errorf("redeem: err = %v, want the store's", err)
		}
		_, err := redeem(withInvites(faultyInvitations{InvitationStore: f.invites, redeem: invite.ErrAlreadyRedeemed}), "acme", inv.Token)
		assertInvalidInvitation(t, err, "a token spent in the meantime")
		deps := f.deps(t, f.factors)
		deps.Activation = faultyActivation{}
		if called, err := redeem(NewInvitationService(deps), "acme", inv.Token); called || !errors.Is(err, errStoreIO) {
			t.Errorf("account: err = %v (Enrol called: %t), want the store's", err, called)
		}
		f.requireRedeemable(t, inv)
	})

	t.Run("throttled", func(t *testing.T) {
		f := newRedemptionFixture(t)
		inv := f.invite(t, "alice")
		limiter := ratelimit.NewTokenBucketLimiter()
		defer limiter.Close()
		deps := f.deps(t, f.factors)
		deps.RedeemLimiter = limiter
		deps.RedeemPerSource = ratelimit.Policy{RatePerSecond: 0.0001, Burst: 5}
		deps.RedeemPerTenant = ratelimit.Policy{RatePerSecond: 1, Burst: 30}
		svc := NewInvitationService(deps)
		source := auth.WithRemoteAddr(ctx, "203.0.113.5:4242")
		for i := range 5 {
			if _, err := svc.PrepareInvitationFactor(source, &PrepareInvitationFactorRequest{TenantID: "acme", Token: inv.Token, Type: auth.AuthFactorFIDO2}); err != nil {
				t.Fatalf("call %d: %v", i, err)
			}
		}
		f.tap.reset()
		_, err := redeemWith(source, svc, inv.Token, enrolling(invitedPasskey("first")))
		assertInvalidInvitation(t, err, "the sixth call of one source")
		if ops := f.tap.log(); len(ops) != 0 {
			t.Errorf("a throttled call reached a store: %+v", ops)
		}
		if _, err := redeemWith(auth.WithRemoteAddr(ctx, "198.51.100.9:1"), svc, inv.Token, enrolling(invitedPasskey("first"))); err != nil {
			t.Errorf("another source: %v", err)
		}
	})
}

// faultyInvitations is an InvitationStore whose Lookup and Redeem answer the
// errors given.
type faultyInvitations struct {
	InvitationStore
	lookup, redeem error
}

func (s faultyInvitations) Lookup(ctx context.Context, tenantID, token string) (*invite.Entity, error) {
	if s.lookup != nil {
		return nil, s.lookup
	}
	return s.InvitationStore.Lookup(ctx, tenantID, token)
}

func (s faultyInvitations) Redeem(ctx context.Context, tenantID, token string) (*invite.Entity, error) {
	if s.redeem != nil {
		return nil, s.redeem
	}
	return s.InvitationStore.Redeem(ctx, tenantID, token)
}

// faultyActivation cannot read the account.
type faultyActivation struct{}

func (faultyActivation) PrepareActivation(context.Context, uint64) (*user.PendingActivation, error) {
	return nil, errStoreIO
}

func (faultyActivation) ActivationCommitted(context.Context, *user.PendingActivation) {}
