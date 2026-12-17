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
	"errors"
	"fmt"
	"sort"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// Txn answers an etcd Txn as one entry of the transaction service: the
// compares, range_end compares included, are decided at the entry's log
// position with an absent key as version, create revision and mod revision
// 0, and the chosen branch takes one revision. Each op answers with its own
// response and the header revision is the entry's.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}
	txn, err := txnFromEtcd(req.Compare, req.Success, req.Failure, 0)
	if err != nil {
		var sqliteKey *service.SQLiteKeyError
		if errors.As(err, &sqliteKey) {
			return nil, revisionStatus("txn", err)
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// An etcd write answers with the revision it wrote at; a store without
	// revision history has none (see Put).
	if (txnWrites(req.Success) || txnWrites(req.Failure)) && !keepsRevisionHistory(s.mvccSvc) {
		return nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	for _, branch := range [][]*pb.RequestOp{req.Success, req.Failure} {
		if _, _, err := writtenKeys(branch); err != nil {
			return nil, err
		}
	}
	// A range at a past revision is not read inside the entry: the engine
	// evaluates a transaction at its own log position only. Reading it after
	// the branch commits could fail (a compacted revision) once the branch's
	// writes are stored, so it is refused before anything is proposed.
	if maxReadRevision(req.Success, req.Failure) > 0 {
		return nil, status.Error(codes.Unimplemented, "txn: a range at a past revision is not supported in a transaction")
	}
	resp, err := s.txSvc.Execute(ctx, txn.Compares, txn.Success, txn.Failure)
	if err != nil {
		return nil, txnStatus(err)
	}
	return s.txnToEtcd(ctx, req.Success, req.Failure, resp)
}

// txnFromEtcd translates an etcd transaction, nested ones included, into the
// transaction service's compares and ops. depth is how deep this
// transaction nests; one deeper than protocol.MaxTxnDepth is refused before
// anything is proposed.
func txnFromEtcd(compares []*pb.Compare, success, failure []*pb.RequestOp, depth int) (*service.TxnOp, error) {
	if depth > protocol.MaxTxnDepth {
		return nil, &InvalidRequestError{Detail: fmt.Sprintf("txn: nested more than %d levels deep", protocol.MaxTxnDepth)}
	}
	txn := &service.TxnOp{}
	for _, c := range compares {
		cmp, err := compareFromEtcd(c)
		if err != nil {
			return nil, err
		}
		txn.Compares = append(txn.Compares, cmp)
		if cmp.Target == service.CompareValue {
			// etcd fails a value compare on a key, or a range, holding no
			// key: there is no value to compare. A version above 0 over the
			// same keys holds exactly when a key is there.
			txn.Compares = append(txn.Compares, service.Compare{
				Key: cmp.Key, RangeEnd: cmp.RangeEnd, Target: service.CompareVersion, Result: service.CompareGreater,
			})
		}
	}
	var err error
	if txn.Success, err = opsFromEtcd(success, depth); err != nil {
		return nil, err
	}
	if txn.Failure, err = opsFromEtcd(failure, depth); err != nil {
		return nil, err
	}
	return txn, nil
}

func compareFromEtcd(c *pb.Compare) (service.Compare, error) {
	if len(c.Key) == 0 {
		return service.Compare{}, &InvalidRequestError{Detail: "compare key is required"}
	}
	cmp := service.Compare{Key: c.Key}
	if len(c.RangeEnd) != 0 {
		cmp.Key, cmp.RangeEnd = txnRangeBounds(c.Key, c.RangeEnd)
	}
	switch c.Result {
	case pb.Compare_EQUAL:
		cmp.Result = service.CompareEqual
	case pb.Compare_GREATER:
		cmp.Result = service.CompareGreater
	case pb.Compare_LESS:
		cmp.Result = service.CompareLess
	case pb.Compare_NOT_EQUAL:
		cmp.Result = service.CompareNotEqual
	default:
		return service.Compare{}, &InvalidRequestError{Detail: fmt.Sprintf("unknown compare result %d", c.Result)}
	}
	switch c.Target {
	case pb.Compare_VERSION:
		cmp.Target, cmp.Version = service.CompareVersion, c.GetVersion()
	case pb.Compare_CREATE:
		cmp.Target, cmp.CreateRevision = service.CompareCreateRevision, c.GetCreateRevision()
	case pb.Compare_MOD:
		cmp.Target, cmp.ModRevision = service.CompareModRevision, c.GetModRevision()
	case pb.Compare_VALUE:
		cmp.Target, cmp.Value = service.CompareValue, c.GetValue()
	case pb.Compare_LEASE:
		cmp.Target, cmp.Lease = service.CompareLease, c.GetLease()
	default:
		return service.Compare{}, &InvalidRequestError{Detail: fmt.Sprintf("unknown compare target %d", c.Target)}
	}
	return cmp, nil
}

func opsFromEtcd(reqs []*pb.RequestOp, depth int) ([]service.Op, error) {
	ops := make([]service.Op, 0, len(reqs))
	for _, r := range reqs {
		op, err := opFromEtcd(r, depth)
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	return ops, nil
}

func opFromEtcd(r *pb.RequestOp, depth int) (service.Op, error) {
	switch o := r.Request.(type) {
	case *pb.RequestOp_RequestRange:
		g := o.RequestRange
		if len(g.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "range key is required"}
		}
		if len(g.RangeEnd) == 0 {
			return service.Op{Type: service.OpGet, Key: g.Key}, nil
		}
		start, end := txnRangeBounds(g.Key, g.RangeEnd)
		return service.Op{Type: service.OpGet, Key: start, RangeEnd: end}, nil
	case *pb.RequestOp_RequestPut:
		p := o.RequestPut
		if len(p.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "put key is required"}
		}
		if p.IgnoreValue || p.IgnoreLease {
			return service.Op{}, &InvalidRequestError{Detail: "a put in a transaction takes no ignore_value or ignore_lease"}
		}
		// A put of a SQLite key is refused as sqlitevfs.GuardedMVCC
		// refuses it: only the SQLite VFS writes a database's pages.
		if err := sqlitevfs.RefuseKey(p.Key); err != nil {
			return service.Op{}, err
		}
		return service.Op{Type: service.OpPut, Key: p.Key, Value: p.Value, LeaseID: p.Lease, PrevKV: p.PrevKv}, nil
	case *pb.RequestOp_RequestDeleteRange:
		d := o.RequestDeleteRange
		if len(d.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "delete key is required"}
		}
		if len(d.RangeEnd) == 0 {
			// A single-key delete of a SQLite key is refused as
			// sqlitevfs.GuardedMVCC refuses its Delete.
			if err := sqlitevfs.RefuseKey(d.Key); err != nil {
				return service.Op{}, err
			}
			// A delete answers the keys it removed, which only the extended
			// format counts: the one-key range [Key, Key+0x00) is proposed
			// in it, so a cluster that has not activated it refuses the
			// transaction before it is proposed rather than answer 0.
			end := append(append([]byte{}, d.Key...), 0)
			return service.Op{Type: service.OpDelete, Key: d.Key, RangeEnd: end, PrevKV: d.PrevKv}, nil
		}
		start, end := txnRangeBounds(d.Key, d.RangeEnd)
		parts, err := sqliteFreeParts(start, end)
		if err != nil {
			return service.Op{}, err
		}
		if len(parts) == 1 {
			return service.Op{Type: service.OpDelete, Key: parts[0][0], RangeEnd: parts[0][1], PrevKV: d.PrevKv}, nil
		}
		// A range across the SQLite key space deletes the parts outside it,
		// as one nested transaction with no compares whose deletes txnToEtcd
		// answers as the one delete.
		if depth+1 > protocol.MaxTxnDepth {
			return service.Op{}, &InvalidRequestError{Detail: fmt.Sprintf("txn: a delete across the SQLite key space nests more than %d levels deep", protocol.MaxTxnDepth)}
		}
		split := &service.TxnOp{}
		for _, p := range parts {
			split.Success = append(split.Success, service.Op{Type: service.OpDelete, Key: p[0], RangeEnd: p[1], PrevKV: d.PrevKv})
		}
		return service.Op{Type: service.OpTxn, Txn: split}, nil
	case *pb.RequestOp_RequestTxn:
		t := o.RequestTxn
		nested, err := txnFromEtcd(t.Compare, t.Success, t.Failure, depth+1)
		if err != nil {
			return service.Op{}, err
		}
		return service.Op{Type: service.OpTxn, Txn: nested}, nil
	default:
		return service.Op{}, &InvalidRequestError{Detail: "unknown operation type"}
	}
}

// writtenKeys applies etcd's duplicate-key rule to one branch, nested
// transactions included: on any one execution path a key is put at most once
// and is not both put and inside a deleted range, wherever the put and the
// delete sit on the path. A nested transaction's success and failure branches
// are mutually exclusive, so they may write the same key. It answers the keys
// the branch puts and the ranges it deletes.
func writtenKeys(reqs []*pb.RequestOp) (map[string]bool, *deletedRanges, error) {
	dels := &deletedRanges{}
	for _, r := range reqs {
		if d := r.GetRequestDeleteRange(); d != nil {
			dels.add(d.Key, d.RangeEnd)
		}
	}
	puts := map[string]bool{}
	claim := func(key string, mayRepeat bool) error {
		if (puts[key] && !mayRepeat) || dels.covers([]byte(key)) {
			return rpctypes.ErrGRPCDuplicateKey
		}
		puts[key] = true
		return nil
	}
	for _, r := range reqs {
		t := r.GetRequestTxn()
		if t == nil {
			continue
		}
		thenPuts, thenDels, err := writtenKeys(t.Success)
		if err != nil {
			return nil, nil, err
		}
		elsePuts, elseDels, err := writtenKeys(t.Failure)
		if err != nil {
			return nil, nil, err
		}
		// A key an earlier sibling puts may not fall in a range this one
		// deletes, on either of its branches: both would run at the entry's
		// one revision. The check runs before this sibling's own puts are
		// claimed, so its branches stay exempt from each other.
		for k := range puts {
			if thenDels.covers([]byte(k)) || elseDels.covers([]byte(k)) {
				return nil, nil, rpctypes.ErrGRPCDuplicateKey
			}
		}
		for k := range thenPuts {
			if err := claim(k, false); err != nil {
				return nil, nil, err
			}
		}
		for k := range elsePuts {
			if err := claim(k, thenPuts[k]); err != nil {
				return nil, nil, err
			}
		}
		dels.union(thenDels)
		dels.union(elseDels)
	}
	for _, r := range reqs {
		if p := r.GetRequestPut(); p != nil {
			if err := claim(string(p.Key), false); err != nil {
				return nil, nil, err
			}
		}
	}
	return puts, dels, nil
}

// deletedRanges is the key ranges a branch deletes: [start, end), a single
// key when end is empty, every key from start on when end is etcd's one 0x00
// byte. covers answers from the ranges sorted by start and merged, so a
// branch of many deletes and puts is checked in n log n.
type deletedRanges struct {
	spans  []deletedSpan
	sorted bool
}

// deletedSpan is one deleted range; an open span has no end.
type deletedSpan struct {
	start, end []byte
	open       bool
}

func (d *deletedRanges) add(key, end []byte) {
	s := deletedSpan{start: key}
	switch {
	case len(end) == 0:
		s.end = append(append([]byte{}, key...), 0)
	case bytes.Equal(end, []byte{0}):
		s.open = true
	default:
		s.end = end
	}
	if s.open || bytes.Compare(s.end, s.start) > 0 {
		d.spans = append(d.spans, s)
		d.sorted = false
	}
}

func (d *deletedRanges) union(o *deletedRanges) {
	d.spans = append(d.spans, o.spans...)
	d.sorted = false
}

func (d *deletedRanges) covers(key []byte) bool {
	if !d.sorted {
		sort.Slice(d.spans, func(i, j int) bool { return bytes.Compare(d.spans[i].start, d.spans[j].start) < 0 })
		merged := d.spans[:0]
		for _, s := range d.spans {
			if n := len(merged); n > 0 && (merged[n-1].open || bytes.Compare(s.start, merged[n-1].end) <= 0) {
				last := &merged[n-1]
				if s.open || (!last.open && bytes.Compare(s.end, last.end) > 0) {
					last.end, last.open = s.end, s.open
				}
				continue
			}
			merged = append(merged, s)
		}
		d.spans, d.sorted = merged, true
	}
	i := sort.Search(len(d.spans), func(i int) bool { return bytes.Compare(d.spans[i].start, key) > 0 })
	if i == 0 {
		return false
	}
	s := d.spans[i-1]
	return s.open || bytes.Compare(key, s.end) < 0
}

// txnToEtcd answers the branch the service chose, op by op, with the
// entry's revision in every header.
func (s *kvServer) txnToEtcd(ctx context.Context, success, failure []*pb.RequestOp, resp *service.TransactionResponse) (*pb.TxnResponse, error) {
	reqs := failure
	if resp.Succeeded {
		reqs = success
	}
	if len(resp.Responses) != len(reqs) {
		return nil, status.Errorf(codes.Internal, "txn: %d responses for %d ops", len(resp.Responses), len(reqs))
	}
	header := responseHeader(s.clusterID, s.memberID, resp.Revision, 0)
	out := &pb.TxnResponse{Header: header, Succeeded: resp.Succeeded, Responses: make([]*pb.ResponseOp, 0, len(reqs))}
	for i, r := range reqs {
		got := resp.Responses[i]
		switch o := r.Request.(type) {
		case *pb.RequestOp_RequestRange:
			g := o.RequestRange
			kvs, count := kvsToEtcd(got.Kvs), rangeCount(got)
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: shapeRange(g, header, kvs, count)}})
		case *pb.RequestOp_RequestPut:
			put := &pb.PutResponse{Header: header}
			if o.RequestPut.PrevKv && len(got.PrevKvs) > 0 {
				put.PrevKv = kvToEtcd(got.PrevKvs[0])
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: put}})
		case *pb.RequestOp_RequestDeleteRange:
			del := &pb.DeleteRangeResponse{Header: header}
			// partResp.Responses[first+j] is parts[j]: the delete's own
			// response, or each part's when it ran as the deletes of its parts.
			parts, partResp, first := []service.OpResponse{got}, resp, i
			if got.Txn != nil {
				// A delete across the SQLite key space ran as the deletes of
				// its parts (see opFromEtcd).
				parts, partResp, first = got.Txn.Responses, got.Txn, 0
			}
			for j, part := range parts {
				del.Deleted += deletedCount(partResp, first+j)
				if o.RequestDeleteRange.PrevKv {
					del.PrevKvs = append(del.PrevKvs, kvsToEtcd(part.PrevKvs)...)
				}
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: del}})
		case *pb.RequestOp_RequestTxn:
			if got.Txn == nil {
				return nil, status.Error(codes.Internal, "txn: a nested transaction answered without its response")
			}
			nested, err := s.txnToEtcd(ctx, o.RequestTxn.Success, o.RequestTxn.Failure, got.Txn)
			if err != nil {
				return nil, err
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: nested}})
		}
	}
	return out, nil
}

// maxReadRevision is the highest revision a range in either branch, nested
// ones included, reads at; 0 when every range reads the entry's state. Txn
// refuses any above 0 before proposal.
func maxReadRevision(branches ...[]*pb.RequestOp) int64 {
	var rev int64
	for _, reqs := range branches {
		for _, r := range reqs {
			if g := r.GetRequestRange(); g != nil {
				rev = max(rev, g.Revision)
			}
			if t := r.GetRequestTxn(); t != nil {
				rev = max(rev, maxReadRevision(t.Success, t.Failure))
			}
		}
	}
	return rev
}

// shapeRange answers a range of a transaction from every key it read, as
// etcd's Range does: the revision filters prune the keys, the sort orders
// them, the limit cuts them and sets more when it cut any, keys_only drops the values and
// count_only the keys. count stays every key in the range.
func shapeRange(g *pb.RangeRequest, header *pb.ResponseHeader, kvs []*mvccpb.KeyValue, count int64) *pb.RangeResponse {
	kept := kvs[:0:0]
	for _, kv := range kvs {
		if (g.MinModRevision > 0 && kv.ModRevision < g.MinModRevision) || (g.MaxModRevision > 0 && kv.ModRevision > g.MaxModRevision) ||
			(g.MinCreateRevision > 0 && kv.CreateRevision < g.MinCreateRevision) || (g.MaxCreateRevision > 0 && kv.CreateRevision > g.MaxCreateRevision) {
			continue
		}
		kept = append(kept, kv)
	}
	// etcd answers in ascending key order when no order is asked for, and a
	// sort target other than the key with no order sorts ascending, as the
	// standalone Range does (rangeOptions): the entry's scan order is not
	// the key order, so a limited page would otherwise skip keys.
	order := g.SortOrder
	if order == pb.RangeRequest_NONE {
		order = pb.RangeRequest_ASCEND
	}
	if order != pb.RangeRequest_NONE {
		less := func(a, b *mvccpb.KeyValue) bool {
			switch g.SortTarget {
			case pb.RangeRequest_VERSION:
				return a.Version < b.Version
			case pb.RangeRequest_CREATE:
				return a.CreateRevision < b.CreateRevision
			case pb.RangeRequest_MOD:
				return a.ModRevision < b.ModRevision
			case pb.RangeRequest_VALUE:
				return bytes.Compare(a.Value, b.Value) < 0
			default:
				return bytes.Compare(a.Key, b.Key) < 0
			}
		}
		sort.SliceStable(kept, func(i, j int) bool {
			if order == pb.RangeRequest_DESCEND {
				return less(kept[j], kept[i])
			}
			return less(kept[i], kept[j])
		})
	}
	resp := &pb.RangeResponse{Header: header, Count: count}
	if g.CountOnly {
		return resp
	}
	// More says the limit cut keys that passed the revision filters, as the
	// standalone Range does; keys the filters dropped are not more to read.
	if g.Limit > 0 && int64(len(kept)) > g.Limit {
		kept = kept[:g.Limit]
		resp.More = true
	}
	if g.KeysOnly {
		for i, kv := range kept {
			kept[i] = &mvccpb.KeyValue{Key: kv.Key, CreateRevision: kv.CreateRevision, ModRevision: kv.ModRevision, Version: kv.Version, Lease: kv.Lease}
		}
	}
	resp.Kvs = kept
	return resp
}

// rangeCount is the keys a get answered for: its Count, or the keys it
// returned when the response carries no count.
func rangeCount(got service.OpResponse) int64 {
	if got.Count > 0 {
		return got.Count
	}
	return int64(len(got.Kvs))
}

// txnWrites reports whether a branch, nested transactions included, puts or
// deletes.
func txnWrites(reqs []*pb.RequestOp) bool {
	for _, r := range reqs {
		switch {
		case r.GetRequestPut() != nil, r.GetRequestDeleteRange() != nil:
			return true
		case r.GetRequestTxn() != nil:
			t := r.GetRequestTxn()
			if txnWrites(t.Success) || txnWrites(t.Failure) {
				return true
			}
		}
	}
	return false
}

// txnRangeBounds maps a non-empty etcd range end of a transaction's compare,
// range or delete to the explicit [start, end) the service authorizes and
// the engine applies, so both see the same bound: a range end of one 0x00
// byte, every key from key on, ends at allKeysEnd, which sorts above every
// key the protocol admits; with key "\x00" it is every key, from "\x01",
// since "\x00" is the reserved 0x00 namespace a transaction may not name.
func txnRangeBounds(key, rangeEnd []byte) ([]byte, []byte) {
	if isAllKeys(key, rangeEnd) {
		return []byte{1}, rangeUpperBound()
	}
	if bytes.Equal(rangeEnd, []byte{0}) {
		return key, rangeUpperBound()
	}
	return key, rangeEnd
}

// sqliteKeysStart and sqliteKeysEnd bound the SQLite key space
// [sqlite/, sqlite0): every key of the sqlitevfs layout (meta, pages, stage
// keys) sorts inside it.
var (
	sqliteKeysStart = []byte("sqlite/")
	sqliteKeysEnd   = []byte("sqlite0")
)

// sqliteFreeParts returns the parts of the range [start, end) outside the
// SQLite key space, in key order, so a ranged delete removes no SQLite key as
// sqlitevfs.GuardedMVCC refuses to delete one. A range wholly inside that
// space is refused with the *service.SQLiteKeyError the guard returns.
func sqliteFreeParts(start, end []byte) ([][2][]byte, error) {
	if bytes.Compare(start, sqliteKeysEnd) >= 0 || bytes.Compare(end, sqliteKeysStart) <= 0 {
		return [][2][]byte{{start, end}}, nil
	}
	var parts [][2][]byte
	if bytes.Compare(start, sqliteKeysStart) < 0 {
		parts = append(parts, [2][]byte{start, sqliteKeysStart})
	}
	if bytes.Compare(end, sqliteKeysEnd) > 0 {
		parts = append(parts, [2][]byte{sqliteKeysEnd, end})
	}
	if len(parts) == 0 {
		return nil, &service.SQLiteKeyError{Key: string(start)}
	}
	return parts, nil
}

// deletedCount is the number of keys the delete at index i of a transaction
// response removed. An etcd-txn entry (protocol.CmdFlagTxnExtended) answers it
// in Deleted and says so with DeletedCounted; an entry in the plain format
// answers it in Count.
func deletedCount(resp *service.TransactionResponse, i int) int64 {
	if resp.DeletedCounted {
		return resp.Responses[i].Deleted
	}
	return resp.Responses[i].Count
}

// txnStatus maps a refused or failed transaction to its gRPC status: a
// request the service refuses to encode is InvalidArgument, a write the
// service rejected before storing it is FailedPrecondition, an inactive
// feature is Unavailable.
func txnStatus(err error) error {
	var encode *service.EncodeRequestError
	if errors.As(err, &encode) {
		return status.Error(codes.InvalidArgument, "txn: "+err.Error())
	}
	var rejected *service.CommandRejectedError
	if errors.As(err, &rejected) {
		return status.Error(codes.FailedPrecondition, "txn: "+err.Error())
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return status.Error(codes.Unavailable, "txn: "+err.Error())
	}
	if isLeaseNotFound(err) {
		return rpctypes.ErrGRPCLeaseNotFound
	}
	return revisionStatus("txn", err)
}
