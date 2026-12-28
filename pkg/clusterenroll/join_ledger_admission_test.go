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

package clusterenroll

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

func recordAdmission(store kvstore.AtomicKVStore, replicaID uint64, addr, identity string, notAfter time.Time, members *quicraft.Membership) error {
	return NewMemberLedger(store, testTrustDomain).RecordAdmission(context.Background(), replicaID, addr, identity, notAfter, members)
}

// putLedgerRecord writes the record of the node at ledgerAddrTwo, with the
// claims it makes.
func putLedgerRecord(t *testing.T, store kvstore.AtomicKVStore, value []byte) {
	t.Helper()
	ctx := context.Background()
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	if rec, ok := parseAdmitted(value); ok {
		if err := claimLedgerMember(ctx, store, uri, rec.ReplicaID, rec.Identity); err != nil {
			t.Fatalf("claimLedgerMember: %v", err)
		}
	}
	if err := store.Put(ctx, joinIdentityPrefix+uri, value); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// An admission a layer above records vouches for the node as a signed join
// request does: member add finds the identity, and the number, the address and
// the key are taken.
func TestMemberLedger_RecordAdmission(t *testing.T) {
	identity, other := ledgerIdentity(t), ledgerIdentity(t)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	past := time.Now().Add(-time.Hour)

	for name, tc := range map[string]struct {
		before     *admittedRecord
		members    *quicraft.Membership
		wantEnd    time.Time
		wantSerial string
	}{
		"unknown node":   {wantEnd: soon},
		"own record":     {before: &admittedRecord{NotAfter: soon, Serial: "9"}, wantEnd: soon, wantSerial: "9"},
		"added by hand":  {before: &admittedRecord{ReplicaID: 2, Identity: identity, Added: true}, wantEnd: soon},
		"same admission": {before: &admittedRecord{NotAfter: soon, Serial: "9", ReplicaID: 2, Identity: identity}, wantEnd: soon, wantSerial: "9"},
		"renewed":        {before: &admittedRecord{NotAfter: soon.Add(-time.Minute), Serial: "9", ReplicaID: 2, Identity: identity}, wantEnd: soon},
		"older certificate": {
			before:  &admittedRecord{NotAfter: soon.Add(time.Minute), Serial: "9", ReplicaID: 2, Identity: identity},
			wantEnd: soon.Add(time.Minute), wantSerial: "9",
		},
		"lapsed": {before: &admittedRecord{NotAfter: past, ReplicaID: 3, Identity: other}, wantEnd: soon},
		"removed member": {
			before:  &admittedRecord{NotAfter: soon.Add(time.Minute), ReplicaID: 3, Identity: other},
			members: &quicraft.Membership{Removed: map[uint64]struct{}{3: {}}}, wantEnd: soon,
		},
		"committed already": {
			members: &quicraft.Membership{
				Nodes:      map[uint64]string{1: ledgerAddrThree, 2: ledgerAddrTwo},
				Identities: map[uint64]string{1: other, 2: identity},
			},
			wantEnd: soon,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			if tc.before != nil {
				putLedgerRecord(t, store, encodeAdmittedRecord(*tc.before))
			}
			if err := recordAdmission(store, 2, ledgerAddrTwo, identity, soon, tc.members); err != nil {
				t.Fatalf("RecordAdmission: %v", err)
			}
			rec := readLedger(t, store, ledgerAddrTwo)
			if rec.ReplicaID != 2 || rec.Identity != identity || !rec.NotAfter.Equal(tc.wantEnd) || rec.Serial != tc.wantSerial {
				t.Fatalf("record = %+v, want replica 2 with its identity until %s, serial %q", rec, tc.wantEnd, tc.wantSerial)
			}
			if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != identity {
				t.Fatalf("AdmittedIdentity = %q, %v; want %q", got, err, identity)
			}
			var mismatch *cluster.MemberAddressMismatchError
			if _, err := resolveLedger(store, 2, ledgerAddrThree, other); !errors.As(err, &mismatch) {
				t.Fatalf("the number for another node = %v, want *MemberAddressMismatchError", err)
			}
		})
	}
}

// Every contradiction is refused with the error member add uses, and leaves
// the ledger as it was.
func TestMemberLedger_RecordAdmissionRefused(t *testing.T) {
	identity, other := ledgerIdentity(t), ledgerIdentity(t)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	recorded := encodeAdmittedRecord(admittedRecord{NotAfter: soon, ReplicaID: 2, Identity: identity})
	committed := &quicraft.Membership{
		Nodes:             map[uint64]string{2: ledgerAddrTwo},
		Identities:        map[uint64]string{2: identity},
		Removed:           map[uint64]struct{}{7: {}},
		RemovedIdentities: map[uint64]string{7: other},
	}
	third := ledgerIdentity(t)

	type admission struct {
		replicaID uint64
		addr      string
		identity  string
		notAfter  time.Time
	}
	conflict := func(err error) bool {
		var e *cluster.MemberIdentityConflictError
		return errors.As(err, &e)
	}
	mismatch := func(err error) bool {
		var e *cluster.MemberAddressMismatchError
		return errors.As(err, &e)
	}
	existing := func(err error) bool {
		var e *ExistingMemberError
		return errors.As(err, &e)
	}
	retired := func(err error) bool {
		var e *RetiredJoinIdentityError
		return errors.As(err, &e)
	}
	is := func(target error) func(error) bool {
		return func(err error) bool { return errors.Is(err, target) }
	}
	invalid := func(err error) bool {
		var e *InvalidJoinIdentityError
		return errors.As(err, &e)
	}
	malformed := func(err error) bool {
		var e *cluster.MemberIdentityFormatError
		return errors.As(err, &e)
	}

	for name, tc := range map[string]struct {
		before  []byte
		members *quicraft.Membership
		admit   admission
		want    func(error) bool
	}{
		"another key for the node":             {recorded, nil, admission{2, ledgerAddrTwo, other, soon}, conflict},
		"another number for the node":          {recorded, nil, admission{3, ledgerAddrTwo, identity, soon}, conflict},
		"the number of another node":           {recorded, nil, admission{2, ledgerAddrThree, other, soon}, mismatch},
		"the key of another node":              {recorded, nil, admission{3, ledgerAddrThree, identity, soon}, mismatch},
		"a join in flight":                     {pendingValue(time.Now().Add(time.Hour)), nil, admission{2, ledgerAddrTwo, identity, soon}, existing},
		"a retired node":                       {encodeRetired("gone"), nil, admission{2, ledgerAddrTwo, identity, soon}, retired},
		"an unreadable record":                 {[]byte("?"), nil, admission{2, ledgerAddrTwo, identity, soon}, existing},
		"committed with another key":           {nil, committed, admission{2, ledgerAddrTwo, third, soon}, conflict},
		"committed with another number":        {nil, committed, admission{3, ledgerAddrTwo, identity, soon}, conflict},
		"committed number at another address":  {nil, committed, admission{2, ledgerAddrThree, third, soon}, mismatch},
		"committed key at another address":     {nil, committed, admission{3, ledgerAddrThree, identity, soon}, mismatch},
		"a removed number":                     {nil, committed, admission{7, ledgerAddrThree, third, soon}, is(quicraft.ErrNodeRemoved)},
		"a removed key":                        {nil, committed, admission{3, ledgerAddrThree, other, soon}, is(quicraft.ErrRemovedMemberIdentity)},
		"no number":                            {nil, nil, admission{0, ledgerAddrTwo, identity, soon}, is(quicraft.ErrZeroReplicaID)},
		"no address":                           {nil, nil, admission{2, "", identity, soon}, invalid},
		"no identity":                          {nil, nil, admission{2, ledgerAddrTwo, "", soon}, malformed},
		"no certificate end":                   {nil, nil, admission{2, ledgerAddrTwo, identity, time.Time{}}, is(errAdmissionExpired)},
		"a certificate that has already ended": {nil, nil, admission{2, ledgerAddrTwo, identity, time.Now().Add(-time.Second)}, is(errAdmissionExpired)},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := kvstore.NewMemoryKVStore()
			if tc.before != nil {
				putLedgerRecord(t, store, tc.before)
			}
			err := recordAdmission(store, tc.admit.replicaID, tc.admit.addr, tc.admit.identity, tc.admit.notAfter, tc.members)
			if !tc.want(err) {
				t.Fatalf("RecordAdmission = %v (%T), want another refusal", err, err)
			}
			if got, gerr := store.Get(ctx, joinIdentityPrefix+uri); gerr != nil || string(got) != string(tc.before) {
				t.Fatalf("record of the known node = %q (err %v), want it unchanged", got, gerr)
			}
			if got, gerr := store.Get(ctx, joinIdentityPrefix+spiffe.NodeURI(testTrustDomain, ledgerAddrThree)); gerr != nil || got != nil {
				t.Fatalf("a refused admission left the record %q (err %v)", got, gerr)
			}
		})
	}

	store := kvstore.NewMemoryKVStore()
	putLedgerRecord(t, store, recorded)
	if err := recordAdmission(store, 3, ledgerAddrTwo, identity, soon, nil); err == nil || !strings.HasSuffix(err.Error(), "is recorded as replica 2, not 3") {
		t.Fatalf("another number for the node = %v, want both numbers named", err)
	}
}

// overtakingStore admits another node with the same number after the ledger
// was checked and before the admission under test claims the number.
type overtakingStore struct {
	kvstore.AtomicKVStore
	overtake func()
}

func (s *overtakingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.write(key, func() (bool, error) { return s.AtomicKVStore.PutIfAbsent(ctx, key, value) })
}

func (s *overtakingStore) CompareAndSwap(ctx context.Context, key string, current, next []byte) (bool, error) {
	return s.write(key, func() (bool, error) { return s.AtomicKVStore.CompareAndSwap(ctx, key, current, next) })
}

func (s *overtakingStore) write(key string, write func() (bool, error)) (bool, error) {
	ok, err := write()
	if overtake := s.overtake; overtake != nil && strings.HasPrefix(key, joinIdentityPrefix) {
		s.overtake = nil
		overtake()
	}
	return ok, err
}

// Of two nodes admitted with one number at the same time one is recorded, and
// the other's record is as it was before.
func TestMemberLedger_RecordAdmissionRace(t *testing.T) {
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	identity, other := ledgerIdentity(t), ledgerIdentity(t)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)

	for name, before := range map[string][]byte{
		"unknown node": nil,
		"own record":   encodeAdmittedRecord(admittedRecord{NotAfter: soon, Serial: "9"}),
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			if before != nil {
				putLedgerRecord(t, store, before)
			}
			racing := &overtakingStore{AtomicKVStore: store, overtake: func() {
				if err := recordAdmission(store, 2, ledgerAddrThree, other, soon, nil); err != nil {
					t.Errorf("the overtaking admission: %v", err)
				}
			}}
			var mismatch *cluster.MemberAddressMismatchError
			if err := recordAdmission(racing, 2, ledgerAddrTwo, identity, soon, nil); !errors.As(err, &mismatch) {
				t.Fatalf("the overtaken admission = %v, want *MemberAddressMismatchError", err)
			}
			if got, err := store.Get(context.Background(), joinIdentityPrefix+uri); err != nil || string(got) != string(before) {
				t.Fatalf("record of the refused node = %q (err %v), want %q", got, err, before)
			}
			if rec := readLedger(t, store, ledgerAddrThree); rec.ReplicaID != 2 || rec.Identity != other {
				t.Fatalf("record of the admitted node = %+v", rec)
			}
		})
	}
}

// deleteFailStore refuses the claims and the deletes of an admission.
type deleteFailStore struct{ kvstore.AtomicKVStore }

func (s deleteFailStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if strings.HasPrefix(key, joinLedgerPrefix) {
		return false, errInjectedFault
	}
	return s.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (deleteFailStore) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return false, errInjectedFault
}

func TestMemberLedger_RecordAdmissionStoreFailures(t *testing.T) {
	identity := ledgerIdentity(t)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)

	for name, before := range map[string][]byte{
		"unknown node":   nil,
		"own record":     encodeAdmittedRecord(admittedRecord{NotAfter: soon}),
		"same admission": encodeAdmittedRecord(admittedRecord{NotAfter: soon, ReplicaID: 2, Identity: identity}),
	} {
		t.Run(name, func(t *testing.T) {
			filled := func() kvstore.AtomicKVStore {
				store := kvstore.NewMemoryKVStore()
				if before != nil {
					putLedgerRecord(t, store, before)
				}
				return store
			}
			whole := &countdownStore{AtomicKVStore: filled()}
			if err := recordAdmission(whole, 2, ledgerAddrTwo, identity, soon, nil); err != nil || whole.calls == 0 {
				t.Fatalf("without a failure: %v after %d operations", err, whole.calls)
			}
			for n := 1; n <= whole.calls; n++ {
				store := filled()
				var storeErr *JoinTokenStoreError
				if err := recordAdmission(&countdownStore{AtomicKVStore: store, failAt: n}, 2, ledgerAddrTwo, identity, soon, nil); !errors.As(err, &storeErr) {
					t.Errorf("store operation %d of %d failed: error = %v, want *JoinTokenStoreError", n, whole.calls, err)
				}
				if got, err := store.Get(context.Background(), joinIdentityPrefix+uri); err != nil || string(got) != string(before) {
					t.Errorf("store operation %d of %d failed: record = %q (err %v), want it unchanged", n, whole.calls, got, err)
				}
			}
		})
	}

	var storeErr *JoinTokenStoreError
	if err := recordAdmission(deleteFailStore{kvstore.NewMemoryKVStore()}, 2, ledgerAddrTwo, identity, soon, nil); !errors.As(err, &storeErr) || !strings.Contains(err.Error(), "compareanddelete") {
		t.Errorf("a record that cannot be taken back = %v, want both failures named", err)
	}
	contended := &racingStore{AtomicKVStore: kvstore.NewMemoryKVStore(), prefix: joinIdentityPrefix}
	if err := recordAdmission(contended, 2, ledgerAddrTwo, identity, soon, nil); !errors.Is(err, errLedgerContended) {
		t.Errorf("a record that keeps changing = %v, want errLedgerContended", err)
	}
}
