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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// fakeHomes places tenants by name; an entry in fail makes InHome error.
type fakeHomes struct {
	home map[string]bool
	fail map[string]bool
}

func (f fakeHomes) InHome(_ context.Context, tenantID string) (bool, error) {
	if f.fail[tenantID] {
		return false, errors.New("placement unavailable")
	}
	return f.home[tenantID], nil
}

func TestPendingSweepLeader_RoutesEachTenantToItsGroupLeader(t *testing.T) {
	ctx := context.Background()
	homes := fakeHomes{
		home: map[string]bool{"iso": true},
		fail: map[string]bool{"broken": true},
	}
	type nodeView struct {
		leadsSystem bool
		leadsHome   map[string]bool
	}
	cases := []struct {
		name   string
		node   nodeView
		tenant string
		want   bool
	}{
		// The system leader holds "iso" sealed: it must not sweep it.
		{"system leader skips an isolated tenant it does not home-lead", nodeView{true, nil}, "iso", false},
		// The home leader is not the system leader: it still sweeps "iso".
		{"home leader sweeps its isolated tenant", nodeView{false, map[string]bool{"iso": true}}, "iso", true},
		{"system leader sweeps the system tenant", nodeView{true, nil}, tenantid.System, true},
		{"system leader sweeps a shared tenant", nodeView{true, nil}, "shared", true},
		{"a follower sweeps no shared tenant", nodeView{false, map[string]bool{"iso": true}}, "shared", false},
		{"a failed placement sweeps nothing", nodeView{true, map[string]bool{"broken": true}}, "broken", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := tc.node
			gate := PendingSweepLeader(
				func() bool { return node.leadsSystem },
				homes,
				func(id string) bool { return node.leadsHome[id] },
			)
			if got := gate(ctx, tc.tenant); got != tc.want {
				t.Fatalf("gate(%q) = %v, want %v", tc.tenant, got, tc.want)
			}
		})
	}
}

func TestPendingSweepLeader_NilParts(t *testing.T) {
	ctx := context.Background()
	if !PendingSweepLeader(nil, nil, nil)(ctx, "any") {
		t.Fatal("standalone (all nil) must sweep every tenant")
	}
	homes := fakeHomes{home: map[string]bool{"iso": true}}
	if PendingSweepLeader(nil, homes, nil)(ctx, "iso") {
		t.Fatal("no home-leader check must never sweep an isolated tenant")
	}
}
