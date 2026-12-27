//go:build qrdb_etcd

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

package etcd

import (
	"context"
	"errors"
	"io"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/metadata"
)

// requireLeaderStream opens a watch stream whose context carries etcd's
// require-leader metadata when requireLeader is set.
func requireLeaderStream(requireLeader bool) *mockWatchStream {
	ctx := context.Background()
	if requireLeader {
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader))
	}
	stream := newMockWatchStream(ctx)
	stream.recvErr = io.EOF
	close(stream.recvCh)
	return stream
}

// TestWatch_RequireLeader proves a require-leader stream is refused with
// ErrGRPCNoLeader while the group has no leader, and served otherwise.
func TestWatch_RequireLeader(t *testing.T) {
	leader := func(has bool) func(context.Context) bool {
		return func(context.Context) bool { return has }
	}
	cases := []struct {
		name          string
		requireLeader bool
		hasLeader     func(context.Context) bool
		wantNoLeader  bool
	}{
		{"require leader, none", true, leader(false), true},
		{"require leader, present", true, leader(true), false},
		{"require leader, single node", true, nil, false},
		{"no require leader, none", false, leader(false), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2, hasLeader: tc.hasLeader}
			err := srv.Watch(requireLeaderStream(tc.requireLeader))
			if got := errors.Is(err, rpctypes.ErrGRPCNoLeader); got != tc.wantNoLeader {
				t.Fatalf("Watch err = %v, want ErrGRPCNoLeader: %v", err, tc.wantNoLeader)
			}
			if !tc.wantNoLeader && !errors.Is(err, io.EOF) {
				t.Fatalf("Watch err = %v, want the stream served until EOF", err)
			}
		})
	}
}
