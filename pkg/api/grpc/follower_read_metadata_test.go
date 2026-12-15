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

package grpc

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	sdkgrpc "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
)

// TestGRPC_FollowerReadMetadata_ReachesKVService proves a follower read the
// SDK gRPC transport sends reaches the KV service as FollowerRead (#2096).
// The proto has no follower-read level, so the SDK encodes it as EVENTUAL in
// the body and names it in the x-qrdb-consistency metadata; a server that
// ignores the metadata serves the read as EVENTUAL.
func TestGRPC_FollowerReadMetadata_ReachesKVService(t *testing.T) {
	kv := newMockKVService()
	kv.store["k"] = []byte("v")
	var (
		mu  sync.Mutex
		got []consistency.ReadOptions
	)
	kv.onGetWithConsistency = func(opts consistency.ReadOptions) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, opts)
	}

	tlsCfg := testServerTLSConfig(t)
	srv := NewServer(kv, newMockAdminService(), "127.0.0.1:0", WithTLS(tlsCfg))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	tr, err := sdkgrpc.New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(&tls.Config{
		RootCAs:    tlsCfg.RootCAs,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS13,
	}))
	if err != nil {
		t.Fatalf("sdk New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("sdk Connect: %v", err)
	}
	defer func() { _ = tr.Close() }()

	val, err := tr.Get(context.Background(), "k", transport.WithConsistency(transport.ConsistencyFollower))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(val) != "v" {
		t.Fatalf("Get = %q, want %q", val, "v")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("GetWithConsistency calls = %d, want 1", len(got))
	}
	if got[0].Consistency != consistency.FollowerRead {
		t.Fatalf("KV service read consistency = %v, want %v", got[0].Consistency, consistency.FollowerRead)
	}
}

// TestReadOptionsFor_Metadata pins readOptionsFor: follower_read in the
// metadata wins over the body's level; any other metadata value, or none,
// leaves the body's level in charge.
func TestReadOptionsFor_Metadata(t *testing.T) {
	eventual := pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL
	withMD := func(v string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs(consistencyMetadataKey, v))
	}

	opts, ok := readOptionsFor(withMD("follower_read"), eventual)
	if !ok || opts.Consistency != consistency.FollowerRead || opts.AllowStale {
		t.Fatalf("follower_read metadata: got %+v, %v; want FollowerRead, true", opts, ok)
	}

	opts, ok = readOptionsFor(withMD("eventual"), eventual)
	if !ok || opts.Consistency != consistency.Eventual {
		t.Fatalf("eventual metadata: got %+v, %v; want Eventual, true", opts, ok)
	}

	opts, ok = readOptionsFor(withMD("bogus"), pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG)
	if !ok || opts.Consistency != consistency.Strong {
		t.Fatalf("unknown metadata: got %+v, %v; want Strong, true", opts, ok)
	}

	if _, ok := readOptionsFor(context.Background(), pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED); ok {
		t.Fatal("no metadata, unspecified level: want the default read path")
	}
}

// TestReadOptionsFor_LinearizableBeatsInheritedFollowerRead: metadata is
// inherited, so a follower_read left in it must not downgrade a call that
// asked for linearizable -- in the request body, or in the metadata beside
// the follower_read in either order.
func TestReadOptionsFor_LinearizableBeatsInheritedFollowerRead(t *testing.T) {
	linearizable := pb.ConsistencyLevel_CONSISTENCY_LEVEL_LINEARIZABLE
	unspecified := pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED
	strong := pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG
	withMD := func(vs ...string) context.Context {
		md := metadata.MD{}
		md.Append(consistencyMetadataKey, vs...)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	for _, c := range []struct {
		name  string
		ctx   context.Context
		level pb.ConsistencyLevel
		want  consistency.Level
	}{
		{"body linearizable, inherited follower_read", withMD("follower_read"), linearizable, consistency.Linearizable},
		{"metadata follower_read then linearizable", withMD("follower_read", "linearizable"), unspecified, consistency.Linearizable},
		{"metadata linearizable then follower_read", withMD("linearizable", "follower_read"), unspecified, consistency.Linearizable},
		{"body strong, inherited follower_read", withMD("follower_read"), strong, consistency.Strong},
		{"body strong, inherited follower_read and linearizable", withMD("follower_read", "linearizable"), strong, consistency.Strong},
		{"metadata strong then follower_read", withMD("strong", "follower_read"), unspecified, consistency.Strong},
		{"metadata follower_read then strong", withMD("follower_read", "strong"), unspecified, consistency.Strong},
		{"metadata follower_read, strong and linearizable", withMD("follower_read", "strong", "linearizable"), unspecified, consistency.Linearizable},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts, ok := readOptionsFor(c.ctx, c.level)
			if !ok || opts.Consistency != c.want {
				t.Fatalf("got %+v, %v; want %v, true", opts, ok, c.want)
			}
		})
	}
}
