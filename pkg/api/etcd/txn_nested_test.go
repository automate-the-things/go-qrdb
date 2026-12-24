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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// nestedPut is a put under levels nested transactions.
func nestedPut(levels int) *pb.RequestOp {
	op := putOp("deep", "v")
	for range levels {
		op = nestedOp(ops(op), nil)
	}
	return op
}

// A Txn that keeps a key's value nests one level less than any other, and
// one level more is refused as the client's error, whichever branch nests.
func TestTxnNested_DepthBesideAKeptValue(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "k", "v")
	keep := keepPutOp("k", "", 0, true, false)
	plain, kept := protocol.MaxTxnDepth-1, protocol.MaxTxnDepth-2
	for _, tc := range []struct {
		name string
		req  *pb.TxnRequest
		want codes.Code
	}{
		{"plain at the limit", &pb.TxnRequest{Success: ops(nestedPut(plain))}, codes.OK},
		{"plain over it", &pb.TxnRequest{Success: ops(nestedPut(plain + 1))}, codes.InvalidArgument},
		{"kept at the limit", &pb.TxnRequest{Success: ops(keep, nestedPut(kept))}, codes.OK},
		{"kept over it", &pb.TxnRequest{Success: ops(keep, nestedPut(kept+1))}, codes.InvalidArgument},
		{"kept over it in the other branch", &pb.TxnRequest{Success: ops(keep), Failure: ops(nestedPut(kept + 1))}, codes.InvalidArgument},
	} {
		if _, err := s.kv.Txn(context.Background(), tc.req); status.Code(err) != tc.want {
			t.Errorf("%s: err = %v, want code %s", tc.name, err, tc.want)
		}
	}
}

// randomSpan is a put of one key of a small alphabet, or a delete of one key,
// a range or every key from one on.
func randomSpan(r *rand.Rand) (put string, del [2][]byte, isPut bool) {
	k := r.Intn(12)
	key := func(i int) []byte { return []byte(fmt.Sprintf("%02d", i)) }
	switch r.Intn(6) {
	case 0:
		return "", [2][]byte{key(k), key(k + 1 + r.Intn(3))}, false
	case 1:
		if r.Intn(4) == 0 {
			return "", [2][]byte{key(k), nil}, false
		}
		return "", [2][]byte{key(k), append(key(k), 0)}, false
	default:
		return string(key(k)), [2][]byte{}, true
	}
}

// The one-pass check of a level against its nested transactions answers as a
// comparison of every pair of writes does.
func TestTxnNested_DuplicateCheckMatchesEveryPair(t *testing.T) {
	type write struct {
		source int
		put    string
		del    [2][]byte
		isPut  bool
	}
	covers := func(d [2][]byte, k string) bool {
		return string(d[0]) <= k && (d[1] == nil || k < string(d[1]))
	}
	r := rand.New(rand.NewSource(1))
	refused := 0
	const rounds = 20000
	for round := range rounds {
		var writes []write
		var levelPuts [][]byte
		var levelDels [][2][]byte
		p := &txnPlan{}
		add := func(source int, puts map[string]struct{}, dels *[][2][]byte) {
			k, d, isPut := randomSpan(r)
			writes = append(writes, write{source, k, d, isPut})
			if isPut {
				puts[k] = struct{}{}
			} else {
				*dels = append(*dels, d)
			}
		}
		own := map[string]struct{}{}
		for range r.Intn(3) {
			add(0, own, &levelDels)
		}
		for k := range own {
			levelPuts = append(levelPuts, []byte(k))
		}
		for i := range 1 + r.Intn(3) {
			step := txnStep{success: &txnPlan{puts: map[string]struct{}{}}, failure: &txnPlan{puts: map[string]struct{}{}}}
			for _, arm := range []*txnPlan{step.success, step.failure} {
				for range r.Intn(3) {
					add(i+1, arm.puts, &arm.dels)
				}
			}
			p.steps = append(p.steps, step)
		}
		want := false
		for _, a := range writes {
			for _, b := range writes {
				if a.source != b.source && a.isPut && ((b.isPut && a.put == b.put) || (!b.isPut && covers(b.del, a.put))) {
					want = true
				}
			}
		}
		err := p.refuseNestedDuplicateKeys(levelPuts, levelDels)
		if got := errors.Is(err, rpctypes.ErrGRPCDuplicateKey); got != want || (err != nil && !got) {
			t.Fatalf("round %d: err = %v, want a duplicate: %t; writes %+v", round, err, want, writes)
		}
		if want {
			refused++
		}
	}
	if refused < rounds/10 || refused > rounds*9/10 {
		t.Fatalf("%d of %d rounds refused: the rounds do not cover both answers", refused, rounds)
	}
}

// The check of a level against its nested transactions costs about what one
// sort of all their writes does, however many transactions hold them: it is
// timed against the single-level check of the same writes, and a check that
// goes over every earlier write again at each nested transaction is far
// outside the bound.
func TestTxnNested_DuplicateCheckCostIsNotPerNestedTxn(t *testing.T) {
	const perStep = 256
	const bound = 20
	var puts [][]byte
	var dels [][2][]byte
	p := &txnPlan{}
	for i := range maxTxnOps {
		arm := &txnPlan{puts: make(map[string]struct{}, perStep)}
		for j := range perStep {
			k := fmt.Sprintf("p/%04d/%04d", j, i)
			arm.puts[k] = struct{}{}
			puts = append(puts, []byte(k))
			d := [2][]byte{[]byte(fmt.Sprintf("d/%04d/%04d", j, i)), []byte(fmt.Sprintf("d/%04d/%04d\x00", j, i))}
			arm.dels = append(arm.dels, d)
			dels = append(dels, d)
		}
		p.steps = append(p.steps, txnStep{success: arm, failure: &txnPlan{}})
	}
	// The fastest of a few runs, so a pause of the machine is not the cost.
	fastest := func(check func() error) time.Duration {
		best := time.Duration(0)
		for range 3 {
			start := time.Now()
			if err := check(); err != nil {
				t.Fatalf("disjoint writes refused: %v", err)
			}
			if d := time.Since(start); best == 0 || d < best {
				best = d
			}
		}
		return best
	}
	flat := fastest(func() error { return refuseDuplicateTxnKeys(puts, dels) })
	nested := fastest(func() error { return p.refuseNestedDuplicateKeys(nil, nil) })
	t.Logf("one level %s, nested %s", flat, nested)
	if nested > bound*flat {
		t.Fatalf("the nested check took %s, over %d times the %s one level of the same writes takes", nested, bound, flat)
	}
}
