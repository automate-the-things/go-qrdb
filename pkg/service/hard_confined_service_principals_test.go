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
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// servicePrincipalKeys returns every key a bound service principal of acme
// leaves in its store: the record, the name's claim and the certificate's.
func servicePrincipalKeys(t *testing.T) []string {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	kv := kvstore.NewMemoryKVStore()
	store, err := serviceprincipal.NewStore(kv, serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	p, err := store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindCertificate(ctx, &serviceprincipal.BindCertificateRequest{
		ID: p.ID, Name: "billing", Issuer: strings.Repeat("a1", 32),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateClientCredential(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	keys, err := kv.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 {
		t.Fatalf("the store wrote %q, want a record and two claims", keys)
	}
	return keys
}

// Every record a service principal writes is confined on the KV, transaction
// and watch services, at the root of a store and in the namespace of each
// tenant of a shared one.
func TestHardConfined_CoversEveryRecordAServicePrincipalWrites(t *testing.T) {
	for _, namespace := range []string{"", "acme/", "system/"} {
		for _, key := range servicePrincipalKeys(t) {
			key = namespace + key
			t.Run(key, func(t *testing.T) {
				root := key[:strings.Index(key, "__sys:")] + hardConfinedWholePrefix(key)
				requireConfinedWhole(t, root, key)
				requireSwapsRefused(t, key)
				requireBatchRefused(t, key)
				requireFilteredFromRanges(t, key)
			})
		}
	}
}

func requireSwapsRefused(t *testing.T, key string) {
	t.Helper()
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[key] = []byte("held")
	confined := NewHardConfinedMVCC(fake)
	_, claimErr := confined.PutIfAbsent(ctx, key, []byte("forged"))
	_, swapErr := confined.CompareAndSwap(ctx, key, []byte("held"), []byte("forged"))
	_, dropErr := confined.CompareAndDelete(ctx, key, []byte("held"))
	_, leaseErr := confined.PutWithLease(ctx, key, []byte("forged"), 1)
	_, revErr := confined.GetRevision(ctx, key)
	entityType, id, _ := strings.Cut(key, "/")
	_, entityErr := confined.PutEntity(ctx, &PutEntityRequest{EntityType: EntityType(entityType), ID: id})
	for verb, err := range map[string]error{
		"put-if-absent": claimErr, "compare-and-swap": swapErr, "compare-and-delete": dropErr,
		"put-with-lease": leaseErr, "get-revision": revErr, "put-entity": entityErr,
		"delete": confined.Delete(ctx, key),
	} {
		if err == nil {
			t.Fatalf("%s succeeded, want a refusal", verb)
		}
		assertHardConfinedError(t, err)
	}
	if string(fake.store[key]) != "held" {
		t.Fatalf("the record changed to %q despite the refusals", fake.store[key])
	}
}

func requireBatchRefused(t *testing.T, key string) {
	t.Helper()
	ctx := context.Background()
	namespace := []byte(key[:len(key)-1])
	end := []byte(confinedPrefixEnd(key))
	for name, op := range map[string]Op{
		"put":          {Type: OpPut, Key: []byte(key)},
		"get":          {Type: OpGet, Key: []byte(key)},
		"range delete": {Type: OpDelete, Key: namespace, RangeEnd: end},
		"open delete":  {Type: OpDelete, Key: namespace, OpenEnd: true},
		"nested": {Type: lock.OpTxn, Txn: &lock.TxnOp{
			Success: []Op{{Type: OpDelete, Key: []byte(key)}},
		}},
	} {
		batchFake, txnFake := &fakeBatch{}, &fakeTxn{}
		_, err := NewHardConfinedBatch(batchFake).Execute(ctx, []Op{op})
		if err == nil || batchFake.called {
			t.Fatalf("batch %s reached the store (error %v), want a refusal", name, err)
		}
		assertHardConfinedError(t, err)
		_, err = NewHardConfinedTransaction(txnFake).Execute(ctx, nil, nil, []Op{op})
		if err == nil || txnFake.called {
			t.Fatalf("transaction %s reached the store (error %v), want a refusal", name, err)
		}
		assertHardConfinedError(t, err)
	}
}

// A range over the record answers the ordinary keys and counts only them.
func requireFilteredFromRanges(t *testing.T, key string) {
	t.Helper()
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[key] = []byte("held")
	fake.store["acme/order"] = []byte("1")
	fake.store["zeta/order"] = []byte("1")
	confined := NewHardConfinedMVCC(fake)
	for _, r := range []struct {
		start, end string
		want       int64
	}{{"", "\xff", 2}, {"acme", "acme~", 1}, {"system", "zzz", 1}, {key, key + "~", 0}} {
		for name, opts := range map[string][]RangeOption{
			"keys": nil, "limited": {WithLimit(10)}, "count": {WithCountOnly()},
		} {
			kvs, count, _, err := confined.Range(ctx, []byte(r.start), []byte(r.end), opts...)
			if err != nil {
				t.Fatal(err)
			}
			if count != r.want {
				t.Fatalf("%s of [%q, %q) counts %d keys, want %d", name, r.start, r.end, count, r.want)
			}
			for _, kv := range kvs {
				if string(kv.Key) == key {
					t.Fatalf("a range over [%q, %q) returned %q", r.start, r.end, key)
				}
			}
		}
	}
	if _, err := confined.(PrefixMover).MovePrefix(ctx, &MovePrefixRequest{Src: key, Dst: "stolen/"}); err == nil {
		t.Fatal("a move of the record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
}

// A limited range answers the first visible keys up to its limit and counts
// those, however many confined records sort before or between them.
func TestHardConfinedMVCC_LimitedRangeAnswersVisibleKeys(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name    string
		visible []string
		limit   int64
		want    []string
	}{
		{"no visible key", nil, 2, nil},
		{"visible keys past the records", []string{"acme/a", "acme/b", "acme/c"}, 2, []string{"acme/a", "acme/b"}},
		{"fewer visible keys than the limit", []string{"acme/a"}, 3, []string{"acme/a"}},
		{"visible keys around the records", []string{"acme/A", "acme/a"}, 2, []string{"acme/A", "acme/a"}},
		{"a visible key before the records", []string{"acme/A", "acme/a"}, 1, []string{"acme/A"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeMVCC()
			for i := range 5 {
				fake.store[fmt.Sprintf("acme/%sid/acme/%d", servicePrincipalConfinedPrefix, i)] = []byte("held")
			}
			for _, key := range tt.visible {
				fake.store[key] = []byte("1")
			}
			confined := NewHardConfinedMVCC(fake)
			check := func(what string, kvs []*KeyValue, count, revision int64, err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, kv := range kvs {
					got = append(got, string(kv.Key))
				}
				if !reflect.DeepEqual(got, tt.want) || count != int64(len(tt.want)) || revision != fake.revision {
					t.Errorf("%s answers %q, count %d at revision %d, want %q counted at %d", what, got, count, revision, tt.want, fake.revision)
				}
			}
			start, end := []byte("acme/"), []byte("acme0")
			kvs, count, revision, err := confined.Range(ctx, start, end, WithLimit(tt.limit))
			check("Range", kvs, count, revision, err)
			kvs, count, revision, err = confined.RangeWithConsistency(ctx, start, end, consistency.ReadOptions{}, WithLimit(tt.limit))
			check("RangeWithConsistency", kvs, count, revision, err)
		})
	}
}

// mintingMVCC commits a service principal's record after each count.
type mintingMVCC struct{ *fakeMVCC }

func (m mintingMVCC) Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	kvs, count, revision, err := m.fakeMVCC.Range(ctx, start, end, opts...)
	if ApplyRangeOptions(opts).CountOnly {
		m.store["acme/"+servicePrincipalConfinedPrefix+"id/acme/1"] = []byte("held")
	}
	return kvs, count, revision, err
}

// A record committed while a range is being counted takes nothing from it that
// the count did not hold.
func TestHardConfinedMVCC_CountIsNeverNegative(t *testing.T) {
	_, count, _, err := NewHardConfinedMVCC(mintingMVCC{newFakeMVCC()}).Range(context.Background(), []byte("acme/"), []byte("acme0"), WithCountOnly())
	if err != nil || count != 0 {
		t.Fatalf("the count of an empty namespace = %d, %v, want 0", count, err)
	}
}

// storeTxn and storeBatch answer reads from a store and record whether an op
// that writes, or a compare, reached it.
type storeTxn struct {
	TransactionServicer
	storeBatch
}

type storeBatch struct {
	BatchServicer
	mvcc    *fakeMVCC
	written bool
}

func (s *storeBatch) answer(ops []Op) []OpResponse {
	out := make([]OpResponse, len(ops))
	for i, op := range ops {
		if op.Type != OpRange {
			s.written = true
			continue
		}
		out[i].Kvs, out[i].Count, _, _ = s.mvcc.Range(context.Background(), op.Key, op.RangeEnd)
	}
	return out
}

func (s *storeBatch) Execute(_ context.Context, ops []Op) (*BatchResponse, error) {
	return &BatchResponse{Responses: s.answer(ops)}, nil
}

func (s *storeTxn) Execute(_ context.Context, compares []Compare, success, _ []Op) (*TransactionResponse, error) {
	s.written = s.written || len(compares) > 0
	return &TransactionResponse{Succeeded: true, Responses: s.answer(success)}, nil
}

// A ranged delete or compare over a tenant's namespace is refused when a
// service principal lives there and open when none does. A read answers the
// rest of the range.
func TestHardConfined_RangesOverATenantAskTheStore(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct{ name, start, end string }{
		{"one tenant", "acme/", "acme0"},
		{"many tenants", "a", "b"},
	} {
		for _, held := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, held %t", tt.name, held), func(t *testing.T) {
				fake := newFakeMVCC()
				fake.store["acme/order"] = []byte("1")
				if held {
					fake.store["acme/"+servicePrincipalConfinedPrefix+"id/acme/1"] = []byte("held")
				}
				start, end := []byte(tt.start), []byte(tt.end)
				check := func(what string, err error, written bool) {
					t.Helper()
					if held {
						if err == nil || written {
							t.Fatalf("%s was applied over a service principal (error %v)", what, err)
						}
						assertHardConfinedError(t, err)
					} else if err != nil || !written {
						t.Fatalf("%s was not applied over ordinary keys: %v", what, err)
					}
				}
				batch := &storeBatch{mvcc: fake}
				_, err := NewHardConfinedBatch(batch).Execute(ctx, []Op{{Type: OpDelete, Key: start, RangeEnd: end}})
				check("a batch delete", err, batch.written)
				txn := &storeTxn{storeBatch: storeBatch{mvcc: fake}}
				_, err = NewHardConfinedTransaction(txn).Execute(ctx, nil, []Op{{Type: OpDelete, Key: start, RangeEnd: end}}, nil)
				check("a transaction delete", err, txn.written)
				txn = &storeTxn{storeBatch: storeBatch{mvcc: fake}}
				_, err = NewHardConfinedTransaction(txn).Execute(ctx, []Compare{{Key: start, RangeEnd: end}}, nil, nil)
				check("a range compare", err, txn.written)

				read := []Op{{Type: OpRange, Key: start, RangeEnd: end}}
				got, err := NewHardConfinedTransaction(txn).Execute(ctx, nil, read, nil)
				if err != nil {
					t.Fatal(err)
				}
				if a := got.Responses[0]; a.Count != 1 || len(a.Kvs) != 1 || string(a.Kvs[0].Key) != "acme/order" {
					t.Fatalf("a transaction read answered %+v, want the order alone", a)
				}
				gotBatch, err := NewHardConfinedBatch(batch).Execute(ctx, read)
				if err != nil {
					t.Fatal(err)
				}
				if a := gotBatch.Responses[0]; a.Count != 1 || len(a.Kvs) != 1 {
					t.Fatalf("a batch read answered %+v, want the order alone", a)
				}
			})
		}
	}
}

// moverMVCC records the move that reached the store.
type moverMVCC struct {
	*fakeMVCC
	got *MovePrefixRequest
}

func (m *moverMVCC) MovePrefix(_ context.Context, req *MovePrefixRequest) (int64, error) {
	m.got = req
	return 7, nil
}

// A move may not carry a service principal out of a tenant's namespace nor put
// a key where one belongs, and moves only the keys that were looked at.
func TestHardConfinedMovePrefix_OverATenantsNamespace(t *testing.T) {
	record := servicePrincipalConfinedPrefix + "id/acme/1"
	for _, tt := range []struct {
		name, key, src, dst string
		refused             bool
	}{
		{"ordinary keys", "a/order", "a/", "b/", false},
		{"a record moved out", "acme/" + record, "acme/", "stolen/", true},
		{"a record moved out by a shorter prefix", "acme/" + record, "ac", "stolen", true},
		{"a record forged", "evil/" + record, "evil/", "acme/", true},
		{"a record forged by a shorter prefix", "evil/x/" + record, "evil/", "ac", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mover := &moverMVCC{fakeMVCC: newFakeMVCC()}
			mover.store[tt.key] = []byte("1")
			_, err := NewHardConfinedMVCC(mover).(PrefixMover).MovePrefix(context.Background(),
				&MovePrefixRequest{Src: tt.src, Dst: tt.dst, ExpectedKeys: 1})
			if tt.refused {
				if err == nil || mover.got != nil {
					t.Fatalf("the move was applied (error %v), want a refusal", err)
				}
				assertHardConfinedError(t, err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := Compare{Key: []byte(tt.key), Target: CompareVersion, Result: CompareGreater}
			if len(mover.got.Compares) != 1 || !reflect.DeepEqual(mover.got.Compares[0], want) {
				t.Fatalf("the move compares %+v, want that %q still exists", mover.got.Compares, tt.key)
			}
		})
	}

	mover := &moverMVCC{fakeMVCC: newFakeMVCC()}
	mover.store["a/order"] = []byte("1")
	_, err := NewHardConfinedMVCC(mover).(PrefixMover).MovePrefix(context.Background(),
		&MovePrefixRequest{Src: "a/", Dst: "b/", ExpectedKeys: 2})
	var conflict *CommandConflictError
	if !errors.As(err, &conflict) || mover.got != nil {
		t.Fatalf("a move of a key that was not looked at: %v, want a conflict", err)
	}
}

// Which ranges and prefixes can reach a tenant's service principals.
func TestTenantConfinedOverlaps(t *testing.T) {
	record := "acme/" + servicePrincipalConfinedPrefix
	for _, tt := range []struct {
		name, start, end string
		want             bool
	}{
		{"one tenant's namespace", "acme/", "acme0", true},
		{"the records themselves", record, confinedPrefixEnd(record), true},
		{"many tenants", "a", "b", true},
		{"names that continue one", "acme", "acmf", true},
		{"another part of the namespace", "acme/orders/", "acme/orders0", false},
		{"past the records", "acme/a", "acme/b", false},
		{"a database's namespace", "acme/db/__sys:", "acme/db/__sys;", false},
		{"one key", "user", "user\x00", false},
		{"a binary key", "user\x01", "user\x02", false},
		{"another internal namespace", "__sys:roles", "__sys:rolet", false},
		{"no tenant", "/", "0", false},
		{"inverted", "b", "a", false},
	} {
		probes := tenantRangesToProbe([]Compare{{Key: []byte(tt.start), RangeEnd: []byte(tt.end)}})
		if got := len(probes) > 0; got != tt.want {
			t.Errorf("%s: a range over [%q, %q) may hold a record = %t, want %t", tt.name, tt.start, tt.end, got, tt.want)
		}
	}
	for prefix, want := range map[string]bool{
		"acme": true, "acme/": true, "acme/__sys:": true, record + "id/": true,
		"acme/orders": false, "acme/db/": false, "user\x01": false, "__sys:roles": false, "/": false,
	} {
		if got := hardConfinedPrefixOverlaps(prefix); got != want {
			t.Errorf("hardConfinedPrefixOverlaps(%q) = %t, want %t", prefix, got, want)
		}
	}
}

// The store's own reads of a tenant's records pass the internal-key filter; a
// broader sweep is stripped of them.
func TestFilterInternalKeys_KeepsServicePrincipalsForTheStoresOwnScan(t *testing.T) {
	keys := servicePrincipalKeys(t)
	for _, root := range hardConfinedTenantRoots {
		got := FilterInternalKeys(keys, root)
		if !strings.HasPrefix(strings.Join(got, "\n"), root) {
			t.Errorf("FilterInternalKeys(%q) = %q, want the store's records", root, got)
		}
	}
	if got := FilterInternalKeys(keys, InternalKeyPrefixSystem); len(got) != 0 {
		t.Errorf("FilterInternalKeys(%q) = %q, want none", InternalKeyPrefixSystem, got)
	}
}
