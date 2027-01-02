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

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyOrderGroup is a replicated group as the index service sees it: every
// proposal is applied, in log order, by each member's state machine, and a
// feature is active only once every member supports it -- a member running a
// binary from before index-key-order does not.
type keyOrderGroup struct {
	service.Host // the methods CreateIndex never calls

	t        *testing.T
	members  []*PebbleStateMachine
	upgraded []bool
	next     uint64
	proposed []protocol.IndexCreateOptions
}

func (g *keyOrderGroup) FeatureEnabled(_ uint64, f feature.Feature) bool {
	if f != featuregate.IndexKeyOrder {
		return true
	}
	return !slices.Contains(g.upgraded, false)
}

func (g *keyOrderGroup) SyncPropose(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	g.t.Helper()
	if cmd[0] == byte(protocol.OpIndexCreate) {
		_, _, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
		if err != nil {
			g.t.Fatalf("DecodeIndexCreateOpts: %v", err)
		}
		g.proposed = append(g.proposed, opts)
	}
	return g.apply(sm.Entry{Cmd: cmd}), nil
}

// SyncRead answers from the first member, as the leader of the group.
func (g *keyOrderGroup) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return g.members[0].Lookup(ctx, query)
}

// apply appends e to the log and applies it on every member, returning the
// first member's result.
func (g *keyOrderGroup) apply(e sm.Entry) sm.Result {
	g.t.Helper()
	g.next++
	e.Index = g.next
	var first sm.Result
	for i, m := range g.members {
		res := applyExtEntries(g.t, m, []sm.Entry{e})
		if i == 0 {
			first = res[0]
		}
	}
	return first
}

// wantMembersAt fails unless every member serves by_n at text encoding want
// and the members' state hashes agree.
func (g *keyOrderGroup) wantMembersAt(want int, when string) {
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

// TestPebbleStateMachine_IndexKeyOrder_MixedVersionGroup: while one member of
// the group runs a binary from before index-key-order, a create of a new
// name through the index service is refused with *feature.NotActiveError and
// proposes nothing, so no member writes the new encoding; an index an earlier
// release created stays in the encoding it has. Once every member supports the
// feature the next create carries KeyOrder and every member rebuilds that
// index in the new encoding. The members' state hashes agree before and after.
func TestPebbleStateMachine_IndexKeyOrder_MixedVersionGroup(t *testing.T) {
	g := &keyOrderGroup{t: t, upgraded: []bool{true, true, false}}
	for range g.upgraded {
		g.members = append(g.members, openExtendedStore(t))
	}
	for i, v := range []string{"a", "a1", "a/x", "a:b"} {
		body, err := json.Marshal(map[string]string{"n": v})
		if err != nil {
			t.Fatalf("marshal %q: %v", v, err)
		}
		g.apply(sm.Entry{Cmd: mustEncode(kv.EncodePut([]byte(fmt.Sprintf("doc/%d", i)), body))})
	}
	svc := service.NewIndexService(g, 1)
	create := func() error {
		return svc.CreateIndex(context.Background(), "by_n", "n", service.IndexConfig{CaseSensitive: true})
	}

	var inactive *feature.NotActiveError
	if err := create(); !errors.As(err, &inactive) {
		t.Fatalf("CreateIndex before every member supports index-key-order = %v, want *feature.NotActiveError", err)
	}
	if len(g.proposed) != 0 {
		t.Fatalf("the refused create proposed %d commands, want none", len(g.proposed))
	}

	// The create an earlier release's leader proposes: no KeyOrder.
	g.apply(sm.Entry{Cmd: createCmd("by_n", "n", protocol.IndexCreateOptions{})})
	g.wantMembersAt(0, "before the feature is active")

	g.upgraded[2] = true
	if err := create(); err != nil {
		t.Fatalf("CreateIndex once every member supports index-key-order: %v", err)
	}
	if len(g.proposed) != 1 || !g.proposed[0].KeyOrder {
		t.Fatalf("proposed creates = %+v, want one with KeyOrder", g.proposed)
	}
	g.wantMembersAt(index.TextEncodingVersion, "after the feature is active")
}
