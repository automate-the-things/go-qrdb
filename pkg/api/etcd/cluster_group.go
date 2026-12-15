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
	"sort"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ServerVersion is the etcd server version Maintenance.Status reports. It is
// a public surface: a client reads it to decide which etcd features to use.
//
// Value: 3.5.13, the lowest etcd release at which the newest Kubernetes
// minors enable every etcd feature they detect. Source: the kube-apiserver
// storage feature checker (k8s.io/apiserver
// pkg/storage/feature/feature_support_checker.go) enables RequestWatchProgress,
// the one feature it detects from Status, only for etcd 3.4.31+, 3.5.13+ or
// 3.6.0+; Kubernetes supports etcd 3.5 and later, so 3.5.13 is the lowest
// supported version at which the check passes.
const ServerVersion = "3.5.13"

// dbSizePage is how many keys one read of the database-size walk takes.
const dbSizePage = 1000

// allKeysStart and allKeysEnd bound the whole keyspace a client can address,
// the interval an etcd all-keys range ("\x00", "\x00") reads.
var (
	allKeysStart = []byte{0}
	allKeysEnd   = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
)

// servingShard returns this host's view of the Raft group that serves the
// listener's database. It refuses, with Unavailable, a listener that names no
// serving group and a group this host does not hold, so Status and
// MemberList never report another group, or the node as a whole, in its place.
func servingShard(ctx context.Context, admin service.AdminServicer, shardID uint64) (*quicraft.ShardInfo, error) {
	if admin == nil {
		return nil, status.Error(codes.Unavailable, "admin service not configured")
	}
	if shardID == 0 {
		return nil, status.Error(codes.Unavailable, "serving group not configured")
	}
	info, err := admin.Status(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "serving group %d: %v", shardID, err)
	}
	for i := range info.Shards {
		if info.Shards[i].ShardID == shardID {
			return &info.Shards[i], nil
		}
	}
	return nil, status.Errorf(codes.Unavailable, "serving group %d is not held by this node", shardID)
}

// groupMembers lists the serving group's members in replica-ID order.
func groupMembers(si *quicraft.ShardInfo) []*pb.Member {
	ids := make([]uint64, 0, len(si.Nodes))
	for id := range si.Nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	members := make([]*pb.Member, 0, len(ids))
	for _, id := range ids {
		addr := si.Nodes[id]
		members = append(members, &pb.Member{
			ID:         id,
			Name:       addr,
			PeerURLs:   []string{addr},
			ClientURLs: []string{addr},
		})
	}
	return members
}

// databaseSize returns the bytes of the database's live keys and values and
// the revision it read them at. It walks the keyspace in pages pinned to the
// first page's revision, so the total is one consistent snapshot.
func databaseSize(ctx context.Context, mvcc service.MVCCKVServicer) (int64, int64, error) {
	start := allKeysStart
	var size, rev int64
	for {
		opts := []service.RangeOption{service.WithLimit(dbSizePage)}
		if rev > 0 {
			opts = append(opts, service.WithRevision(rev))
		}
		kvs, _, readRev, err := mvcc.Range(ctx, start, allKeysEnd, opts...)
		if err != nil {
			return 0, 0, err
		}
		if rev == 0 {
			rev = readRev
		}
		for _, kv := range kvs {
			size += int64(len(kv.Key) + len(kv.Value))
		}
		if len(kvs) < dbSizePage {
			return size, rev, nil
		}
		last := kvs[len(kvs)-1].Key
		start = append(append(make([]byte, 0, len(last)+1), last...), 0)
	}
}
