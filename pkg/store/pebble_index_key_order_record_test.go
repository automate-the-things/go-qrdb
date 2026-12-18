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

package store

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyOrderRecordGroup is a replicated group in which index-key-order and the
// index catalog are active on every member, but some members run the apply
// written before index-key-order-record: they ignore
// IndexCreateFlagKeyOrderRecord and apply every create by the earlier rules.
// The feature is active only once no such member is left.
type keyOrderRecordGroup struct {
	service.Host // the methods CreateIndex never calls

	t        *testing.T
	members  []*PebbleStateMachine
	earlier  []bool
	next     uint64
	proposed []protocol.IndexCreateOptions
}

func (g *keyOrderRecordGroup) FeatureEnabled(_ uint64, f feature.Feature) bool {
	if f != featuregate.IndexKeyOrderRecord {
		return true
	}
	return !slices.Contains(g.earlier, true)
}

func (g *keyOrderRecordGroup) SyncPropose(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	g.t.Helper()
	if cmd[0] == byte(protocol.OpIndexCreate) {
		_, _, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
		if err != nil {
			g.t.Fatalf("DecodeIndexCreateOpts: %v", err)
		}
		g.proposed = append(g.proposed, opts)
	}
	return g.apply(cmd), nil
}

// apply appends cmd to the log and applies it on every member; a member of
// the earlier apply sees an index create without IndexCreateFlagKeyOrderRecord.
func (g *keyOrderRecordGroup) apply(cmd []byte) sm.Result {
	g.t.Helper()
	g.next++
	var first sm.Result
	for i, m := range g.members {
		memberCmd := cmd
		if g.earlier[i] && cmd[0] == byte(protocol.OpIndexCreate) {
			name, field, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
			if err != nil {
				g.t.Fatalf("DecodeIndexCreateOpts: %v", err)
			}
			opts.KeyOrderRecord = false
			memberCmd = mustEncode(protocol.EncodeIndexCreateOpts(name, field, opts))
		}
		res := applyExtEntries(g.t, m, []sm.Entry{{Index: g.next, Cmd: memberCmd}})
		if i == 0 {
			first = res[0]
		}
	}
	return first
}

// wantMembers fails unless every member serves by_n at text encoding want,
// holds a catalog record for it exactly when recorded, answers as a scan of
// the records does when the encoding is the ordered one (the raw encoding
// confuses keyOrderStoreValues), and the members' state hashes agree.
func (g *keyOrderRecordGroup) wantMembers(want int, recorded bool, when string) {
	g.t.Helper()
	var hashes []uint64
	for i, m := range g.members {
		m.mu.RLock()
		idx, ok := m.indexes["by_n"]
		m.mu.RUnlock()
		if !ok {
			g.t.Fatalf("%s: member %d serves no index by_n", when, i)
		}
		if got := index.TextEncodingOf(idx); got != want {
			g.t.Errorf("%s: member %d holds by_n at text encoding %d, want %d", when, i, got, want)
		}
		if got := catalogRecorded(g.t, m); got != recorded {
			g.t.Errorf("%s: member %d holds a catalog record: %v, want %v", when, i, got, recorded)
		}
		if want == index.TextEncodingVersion {
			wantStoreAnswersFullScan(g.t, m, when)
		}
		h, err := m.GetHash()
		if err != nil {
			g.t.Fatalf("%s: member %d GetHash: %v", when, i, err)
		}
		hashes = append(hashes, h)
	}
	for i, h := range hashes {
		if h != hashes[0] {
			g.t.Errorf("%s: member %d state hash %x, member 0 %x", when, i, h, hashes[0])
		}
	}
}

// newKeyOrderRecordGroup opens a group whose members hold the
// keyOrderStoreValues records; earlier marks the members of the earlier apply.
func newKeyOrderRecordGroup(t *testing.T, earlier ...bool) *keyOrderRecordGroup {
	t.Helper()
	g := &keyOrderRecordGroup{t: t, earlier: earlier}
	for range earlier {
		g.members = append(g.members, openExtendedStore(t))
	}
	for _, e := range keyOrderPuts(t, 1) {
		g.apply(e.Cmd)
	}
	return g
}

// createThroughService proposes a case-sensitive by_n create through the
// index service and returns the options it proposed.
func (g *keyOrderRecordGroup) createThroughService() protocol.IndexCreateOptions {
	g.t.Helper()
	svc := service.NewIndexService(g, 1)
	if err := svc.CreateIndex(context.Background(), "by_n", "n", service.IndexConfig{CaseSensitive: true}); err != nil {
		g.t.Fatalf("CreateIndex: %v", err)
	}
	return g.proposed[len(g.proposed)-1]
}

// TestPebbleStateMachine_KeyOrderRecord_MixedVersionGroup (go-qrdb#2633):
// with index-key-order and the index catalog active, a group in which one
// member ignores IndexCreateFlagKeyOrderRecord is proposed creates of the
// earlier form only, and the new apply and the earlier one end every create
// with equal state -- the earlier form's ordered build with its catalog
// record, and a re-create without the key order that changes nothing. Once
// every member knows the flag the next create carries it, and every member
// records the definition.
func TestPebbleStateMachine_KeyOrderRecord_MixedVersionGroup(t *testing.T) {
	g := newKeyOrderRecordGroup(t, false, false, true)

	proposed := g.createThroughService()
	if !proposed.KeyOrder || !proposed.Catalog || proposed.KeyOrderRecord {
		t.Fatalf("proposed %+v while a member ignores the flag, want KeyOrder and Catalog without KeyOrderRecord", proposed)
	}
	g.wantMembers(index.TextEncodingVersion, true, "an earlier-form ordered create")

	g.apply(mustEncode(protocol.EncodeIndexCreateOpts("by_n", "n", protocol.IndexCreateOptions{Catalog: true})))
	g.wantMembers(index.TextEncodingVersion, true, "an earlier-form create without the key order")

	g.createThroughService()
	g.wantMembers(index.TextEncodingVersion, true, "an earlier-form ordered create again")

	// The first create of the revised form over the earlier-form index
	// rebuilds it and records its definition on every member.
	g.earlier[2] = false
	proposed = g.createThroughService()
	if !proposed.KeyOrder || !proposed.KeyOrderRecord {
		t.Fatalf("proposed %+v once every member knows the flag, want KeyOrder and KeyOrderRecord", proposed)
	}
	g.wantMembers(index.TextEncodingVersion, true, "a create of the revised form")
}

// snapshotInto saves src's snapshot and recovers dst from it.
func snapshotInto(t *testing.T, src, dst *PebbleStateMachine) {
	t.Helper()
	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
}

// TestPebbleStateMachine_KeyOrderRecord_MixedVersionSnapshot (go-qrdb#2633):
// a member of the new apply and one of the earlier apply that each built
// by_n from an earlier-form ordered create recover from each other's snapshot
// with equal state: both restore the index from the catalog record the
// earlier-form create wrote.
func TestPebbleStateMachine_KeyOrderRecord_MixedVersionSnapshot(t *testing.T) {
	g := newKeyOrderRecordGroup(t, false, true)
	if proposed := g.createThroughService(); proposed.KeyOrderRecord {
		t.Fatalf("proposed %+v while a member ignores the flag, want no KeyOrderRecord", proposed)
	}
	g.wantMembers(index.TextEncodingVersion, true, "before the snapshot")

	snapshotInto(t, g.members[1], g.members[0])
	g.wantMembers(index.TextEncodingVersion, true, "the new member recovered from the earlier member's snapshot")

	snapshotInto(t, g.members[0], g.members[1])
	g.wantMembers(index.TextEncodingVersion, true, "the earlier member recovered from the new member's snapshot")
}

// TestPebbleStateMachine_KeyOrderEarlierFormKeepsMainRules (go-qrdb#2633): a
// key-order create of the earlier form, applied by the new code, gives what
// the apply before the flag gives -- an upgrade of a raw index to the ordered
// encoding with its catalog record, and a re-create without the key order
// that changes nothing -- and the first revised-form create over that index
// rebuilds and records it, after which neither form changes it.
func TestPebbleStateMachine_KeyOrderEarlierFormKeepsMainRules(t *testing.T) {
	s := openExtendedStore(t)
	applyExtEntries(t, s, keyOrderPuts(t, 1))
	entry := uint64(len(keyOrderStoreValues))
	create := func(opts protocol.IndexCreateOptions) {
		t.Helper()
		entry++
		applyExtEntries(t, s, []sm.Entry{keyOrderCreate(entry, "n", opts)})
	}
	want := func(encoding int, recorded bool, when string) {
		t.Helper()
		if got := servedTextEncoding(t, s); got != encoding {
			t.Errorf("%s: by_n served at text encoding %d, want %d", when, got, encoding)
		}
		if got := catalogRecorded(t, s); got != recorded {
			t.Errorf("%s: catalog record held: %v, want %v", when, got, recorded)
		}
		if encoding == index.TextEncodingVersion {
			wantStoreAnswersFullScan(t, s, when)
		}
	}

	create(protocol.IndexCreateOptions{Catalog: true})
	want(0, false, "a raw create")
	create(protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	want(index.TextEncodingVersion, true, "an earlier-form ordered create over the raw index")
	create(protocol.IndexCreateOptions{Catalog: true})
	want(index.TextEncodingVersion, true, "an earlier-form re-create without the key order")

	create(protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})
	want(index.TextEncodingVersion, true, "a revised-form ordered create over the earlier-form index")
	if !s.indexKeyOrderRecord["by_n"] {
		t.Error("the revised-form create over the earlier-form index left it unmarked")
	}
	create(protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})
	want(index.TextEncodingVersion, true, "the revised-form create again")
	create(protocol.IndexCreateOptions{Catalog: true})
	want(index.TextEncodingVersion, true, "a re-create without the key order over a revised-form index")
}
