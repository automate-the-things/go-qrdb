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
	"slices"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"

	kv "github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// kvToEtcd converts a qrdb KeyValue to an etcd mvccpb.KeyValue.
func kvToEtcd(src *kv.KeyValue) *mvccpb.KeyValue {
	if src == nil {
		return nil
	}
	return &mvccpb.KeyValue{
		Key:            src.Key,
		Value:          src.Value,
		CreateRevision: src.CreateRevision,
		ModRevision:    src.ModRevision,
		Version:        src.Version,
		Lease:          src.LeaseID,
	}
}

// sortedByKey returns a copy of kvs in key order.
func sortedByKey(kvs []*kv.KeyValue) []*kv.KeyValue {
	out := slices.Clone(kvs)
	slices.SortFunc(out, func(a, b *kv.KeyValue) int { return bytes.Compare(a.Key, b.Key) })
	return out
}

// kvsToEtcd converts a slice of qrdb KeyValues to etcd mvccpb.KeyValues.
func kvsToEtcd(kvs []*kv.KeyValue) []*mvccpb.KeyValue {
	if len(kvs) == 0 {
		return nil
	}
	out := make([]*mvccpb.KeyValue, len(kvs))
	for i, v := range kvs {
		out[i] = kvToEtcd(v)
	}
	return out
}

// responseHeader builds an etcd ResponseHeader from the server state.
func responseHeader(clusterID, memberID uint64, revision int64, raftTerm uint64) *pb.ResponseHeader {
	return &pb.ResponseHeader{
		ClusterId: clusterID,
		MemberId:  memberID,
		Revision:  revision,
		RaftTerm:  raftTerm,
	}
}

// isAllKeys returns true when the range covers all keys (key="\x00", end="\x00").
func isAllKeys(key, rangeEnd []byte) bool {
	return len(key) == 1 && key[0] == 0 && len(rangeEnd) == 1 && rangeEnd[0] == 0
}

// clientKeysStart is the lowest key a client can write to a store that keeps
// the 0x00 namespace for its own records (a database served from its own
// Raft group, whose keyspace is unprefixed): every key that begins with 0x00
// sorts below it, and every other key at or above it.
var clientKeysStart = []byte{1}

// etcdRangeBounds maps an etcd key and range_end onto the half-open interval
// [start, end) the store addresses. It is the one mapping Range, DeleteRange
// and the compares and operations of a Txn share, so a key and range_end
// address the same keys in each:
//
//   - an empty range_end is the one key: end is nil;
//   - a range_end of one 0x00 byte is every key from key on: end is
//     allKeysEnd, above every key a client can write, a key of 0xff bytes up
//     to the longest a client can write included;
//   - key and range_end both one 0x00 byte are every key a client can write:
//     start is floor;
//   - any other range_end is the range [key, range_end).
//
// floor is the lowest key a client can write: allKeysStart where the store
// accepts a key that begins with 0x00 (a namespaced database, whose keys all
// sit under its prefix), clientKeysStart where it keeps that namespace for its
// own records (see service.ReservesZeroNamespace). A range that starts below
// floor and ends above it starts at floor, so it names no key the store
// refuses to address; it names no fewer keys a client wrote, as none lies
// below floor. A range that starts below floor and ends at or below it holds
// no key a client can write, and a range whose end does not sort after its
// start, [b, b) or [c, b), holds no key at all: none reports either as the
// empty interval, which every operation treats alike: it reads no key,
// deletes none and compares as an absent key.
//
// start and end are not copies: each is the request's own key or range_end,
// floor, or the shared allKeysEnd, which no caller modifies.
func etcdRangeBounds(key, rangeEnd, floor []byte) (start, end []byte, none bool) {
	switch {
	case len(rangeEnd) == 0:
		return key, nil, false
	case isAllKeys(key, rangeEnd):
		start, end = allKeysStart, allKeysEnd
	case len(rangeEnd) == 1 && rangeEnd[0] == 0:
		start, end = key, allKeysEnd
	default:
		start, end = key, rangeEnd
	}
	if bytes.Compare(start, floor) < 0 {
		if bytes.Compare(end, floor) <= 0 {
			return nil, nil, true
		}
		start = floor
	}
	if bytes.Compare(end, start) <= 0 {
		return nil, nil, true
	}
	return start, end, false
}
