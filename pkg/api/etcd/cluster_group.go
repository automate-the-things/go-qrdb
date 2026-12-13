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
	"bytes"
	"context"
	"sort"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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
// the interval an etcd all-keys range ("\x00", "\x00") reads. The store has no
// unbounded end (a nil end is a single-key read, and a namespaced view maps an
// empty end to its prefix successor, which is nil for an empty prefix), so the
// end is a key above every key a client can write: every client key is at most
// protocol.MaxClientKeyLength bytes, and so sorts below MaxClientKeyLength+1
// bytes of 0xff, including a key that starts with any run of 0xff bytes.
var (
	allKeysStart = []byte{0}
	allKeysEnd   = bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength+1)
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

// dbSizeLiveWalks is how many walks of the live store databaseSize tries
// before it pins one to a revision.
const dbSizeLiveWalks = 3

// databaseSize returns the bytes of the database's live keys and values and
// the revision they were read at.
//
// It walks the live store rather than one pinned to a revision it probed
// first: a read pinned at or below the compaction floor is refused, and
// compacting to the current revision puts the floor exactly there. Each page
// reports the store's revision, so a walk whose pages all report one
// revision read one consistent state, and that is the revision returned. A
// walk that saw the store move is retried; after dbSizeLiveWalks of them the
// last walk is pinned to the newest revision seen, which writes since put
// above the floor of any compaction requested before them.
func databaseSize(ctx context.Context, mvcc service.MVCCKVServicer) (int64, int64, error) {
	var rev int64
	for range dbSizeLiveWalks {
		size, seen, moved, err := walkDatabaseSize(ctx, mvcc, 0)
		if err != nil || !moved {
			return size, seen, err
		}
		rev = seen
	}
	size, _, _, err := walkDatabaseSize(ctx, mvcc, rev)
	return size, rev, err
}

// walkDatabaseSize sums the bytes of the live keys and values page by page.
// With pin 0 it reads the live store, and rev is the revision its first page
// reported; it stops early, with moved set and rev the newer revision, at a
// page that reports another. With pin > 0 every page reads at pin.
//
// The store returns a range in its own order -- by key length, then bytes --
// which a cursor "just after the last key" cannot resume: it would read a
// shorter key after the cursor again and skip a longer key before it. Each
// page therefore asks for key order, which the store applies before the
// limit, so the cursor resumes exactly after the page.
func walkDatabaseSize(ctx context.Context, mvcc service.MVCCKVServicer, pin int64) (size, rev int64, moved bool, err error) {
	start := allKeysStart
	for {
		opts := []service.RangeOption{
			service.WithLimit(dbSizePage),
			service.WithSort(service.SortAscend, service.SortByKey),
		}
		if pin > 0 {
			opts = append(opts, service.WithRevision(pin))
		}
		kvs, _, pageRev, err := mvcc.Range(ctx, start, allKeysEnd, opts...)
		if err != nil {
			return 0, 0, false, err
		}
		switch {
		case pin > 0:
			rev = pin
		case rev == 0:
			rev = pageRev
		case pageRev != rev:
			return 0, pageRev, true, nil
		}
		for _, kv := range kvs {
			size += int64(len(kv.Key) + len(kv.Value))
		}
		if len(kvs) < dbSizePage {
			return size, rev, false, nil
		}
		last := kvs[len(kvs)-1].Key
		start = append(append(make([]byte, 0, len(last)+1), last...), 0)
	}
}
