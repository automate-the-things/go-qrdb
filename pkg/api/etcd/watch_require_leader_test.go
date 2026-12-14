//go:build qrdb_etcd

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
