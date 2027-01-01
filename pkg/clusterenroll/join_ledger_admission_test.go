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

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
)

func recordAdmission(store kvstore.AtomicKVStore, replicaID uint64, addr, identity string, notAfter time.Time, members *memberidentity.Membership) error {
	return recordMarkedAdmission(store, replicaID, addr, identity, notAfter, false, members)
}

func recordMarkedAdmission(store kvstore.AtomicKVStore, replicaID uint64, addr, identity string, notAfter time.Time, systemNode bool, members *memberidentity.Membership) error {
	return NewMemberLedger(store, testTrustDomain).RecordAdmission(context.Background(), replicaID, addr, identity, notAfter, systemNode, members)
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
		members    *memberidentity.Membership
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
			members: &memberidentity.Membership{Removed: map[uint64]struct{}{3: {}}}, wantEnd: soon,
		},
		"committed already": {
			members: &memberidentity.Membership{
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
			var mismatch *memberidentity.AddressMismatchError
			if _, err := resolveLedger(store, 2, ledgerAddrThree, other); !errors.As(err, &mismatch) {
				t.Fatalf("the number for another node = %v, want *AddressMismatchError", err)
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
	committed := &memberidentity.Membership{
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
		var e *memberidentity.ConflictError
		return errors.As(err, &e)
	}
	mismatch := func(err error) bool {
		var e *memberidentity.AddressMismatchError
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
		var e *memberidentity.FormatError
		return errors.As(err, &e)
	}

	for name, tc := range map[string]struct {
		before  []byte
		members *memberidentity.Membership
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
		"a removed number":                     {nil, committed, admission{7, ledgerAddrThree, third, soon}, is(memberidentity.ErrReplicaRemoved)},
		"a removed key":                        {nil, committed, admission{3, ledgerAddrThree, other, soon}, is(memberidentity.ErrIdentityRemoved)},
		"no number":                            {nil, nil, admission{0, ledgerAddrTwo, identity, soon}, is(memberidentity.ErrZeroReplicaID)},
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
// An admission records a node as a system node only where it says so, and its
// repeat has to say the same. Only the renewal of a committed member may leave
// the mark out and keep it.
func TestMemberLedger_RecordAdmissionSystemNode(t *testing.T) {
	identity, other := ledgerIdentity(t), ledgerIdentity(t)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	earlier, past := soon.Add(-time.Minute), time.Now().Add(-time.Hour)
	member := &memberidentity.Membership{
		Observers:  map[uint64]string{2: ledgerAddrTwo},
		Identities: map[uint64]string{2: identity},
	}
	admitted := func(notAfter time.Time, marked bool) *admittedRecord {
		return &admittedRecord{NotAfter: notAfter, ReplicaID: 2, Identity: identity, SystemNode: marked}
	}
	added := func(marked bool) *admittedRecord {
		return &admittedRecord{ReplicaID: 2, Identity: identity, Added: true, SystemNode: marked}
	}

	for name, tc := range map[string]struct {
		before  *admittedRecord
		members *memberidentity.Membership
		says    bool
		want    bool
		refused bool
	}{
		"unknown node that is none":              {},
		"unknown node that is one":               {says: true, want: true},
		"repeat that is none":                    {before: admitted(soon, false)},
		"repeat that is one":                     {before: admitted(soon, true), says: true, want: true},
		"repeat with a later end that is one":    {before: admitted(earlier, true), says: true, want: true},
		"repeat that no longer says it":          {before: admitted(soon, true), want: true, refused: true},
		"repeat of a member that does not":       {before: admitted(soon, true), members: member, want: true, refused: true},
		"later end, no member, does not say it":  {before: admitted(earlier, true), want: true, refused: true},
		"renewal of a member":                    {before: admitted(earlier, true), members: member, want: true},
		"repeat that says it for the first time": {before: admitted(soon, false), says: true, refused: true},
		"renewal that says it for the first time": {
			before: admitted(earlier, false), members: member, says: true, refused: true,
		},
		"lapsed, and none now":               {before: admitted(past, true)},
		"lapsed, and one now":                {before: admitted(past, false), says: true, want: true},
		"lapsed admission of a member":       {before: admitted(past, true), members: member, want: true},
		"lapsed, and another key":            {before: &admittedRecord{NotAfter: past, ReplicaID: 2, Identity: other, SystemNode: true}},
		"added by hand, and one now":         {before: added(false), says: true, want: true},
		"added by hand, and none now":        {before: added(false)},
		"marked member that was added":       {before: added(true), members: member, want: true},
		"own record, and one now":            {before: &admittedRecord{NotAfter: soon}, says: true, want: true},
		"removed member that was one before": {before: &admittedRecord{NotAfter: soon, ReplicaID: 3, Identity: other, SystemNode: true}, members: &memberidentity.Membership{Removed: map[uint64]struct{}{3: {}}}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			key := joinIdentityPrefix + spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
			store := kvstore.NewMemoryKVStore()
			if tc.before != nil {
				putLedgerRecord(t, store, encodeAdmittedRecord(*tc.before))
			}
			before, err := store.Get(ctx, key)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			err = recordMarkedAdmission(store, 2, ledgerAddrTwo, identity, soon, tc.says, tc.members)
			if rec := readLedger(t, store, ledgerAddrTwo); rec.SystemNode != tc.want {
				t.Fatalf("recorded as a system node: %t, want %t (RecordAdmission = %v)", rec.SystemNode, tc.want, err)
			}
			if !tc.refused {
				if err != nil {
					t.Fatalf("RecordAdmission: %v", err)
				}
				if rec := readLedger(t, store, ledgerAddrTwo); !rec.NotAfter.Equal(soon) {
					t.Fatalf("record until %s, want %s", rec.NotAfter, soon)
				}
				return
			}
			var conflict *memberidentity.ConflictError
			if !errors.As(err, &conflict) || conflict.ReplicaID != 2 || !strings.Contains(err.Error(), "recorded as a system node") {
				t.Fatalf("RecordAdmission = %v (%T), want *ConflictError that names the mark", err, err)
			}
			if after, gerr := store.Get(ctx, key); gerr != nil || string(after) != string(before) {
				t.Fatalf("a refused admission left %q (err %v), want %q", after, gerr, before)
			}
		})
	}
}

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
			var mismatch *memberidentity.AddressMismatchError
			if err := recordAdmission(racing, 2, ledgerAddrTwo, identity, soon, nil); !errors.As(err, &mismatch) {
				t.Fatalf("the overtaken admission = %v, want *AddressMismatchError", err)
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
	if err := recordAdmission(deleteFailStore{kvstore.NewMemoryKVStore()}, 2, ledgerAddrTwo, identity, soon, nil); !errors.As(err, &storeErr) || storeErr.Op != opRestore ||
		!strings.Contains(err.Error(), "compareanddelete") || !strings.Contains(err.Error(), "putifabsent") {
		t.Errorf("a record that cannot be taken back = %v, want both failures named and the restore first", err)
	}
	contended := &racingStore{AtomicKVStore: kvstore.NewMemoryKVStore(), prefix: joinIdentityPrefix}
	if err := recordAdmission(contended, 2, ledgerAddrTwo, identity, soon, nil); !errors.Is(err, errLedgerContended) {
		t.Errorf("a record that keeps changing = %v, want errLedgerContended", err)
	}
}
