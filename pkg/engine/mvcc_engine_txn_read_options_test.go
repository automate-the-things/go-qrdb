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

package engine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// shapedOp is a range or delete op of an extended transaction carrying
// read options; an empty rangeEnd is none.
func shapedOp(op byte, key, rangeEnd string, ro protocol.ReadOptions) []byte {
	var end []byte
	if rangeEnd != "" {
		end = []byte(rangeEnd)
	}
	return protocol.EncodeOpExt(mustEncode(protocol.EncodeOp(op, []byte(key), protocol.EncodeReadOptions(ro), end, 0)), protocol.OpFlagReadOptions)
}

// newReadOptionsEngine is an engine holding b, c, aa and ab, which the store
// visits by length and then by bytes (b, c, aa, ab), not in byte order.
func newReadOptionsEngine(t *testing.T) *MVCCEngine {
	t.Helper()
	eng, stg := newMVCCEngine(t)
	t.Cleanup(func() { _ = stg.Close() })
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("b"), []byte("vb"), 0),
		mvccPutEntry(2, []byte("c"), []byte("vc"), 0),
		mvccPutEntry(3, []byte("aa"), []byte("vaa"), 0),
		mvccPutEntry(4, []byte("ab"), []byte("vab"), 0),
	})
	return eng
}

func kvKeys(r protocol.TxnOpResult) []string {
	keys := make([]string, len(r.Kvs))
	for i, kv := range r.Kvs {
		keys[i] = string(kv.Key)
	}
	return keys
}

func wantKeys(t *testing.T, what string, r protocol.TxnOpResult, count int64, keys ...string) {
	t.Helper()
	got := kvKeys(r)
	if r.Count != count || len(got) != len(keys) {
		t.Fatalf("%s = keys %q count %d, want keys %q count %d", what, got, r.Count, keys, count)
	}
	for i := range keys {
		if got[i] != keys[i] {
			t.Fatalf("%s = keys %q count %d, want keys %q count %d", what, got, r.Count, keys, count)
		}
	}
}

// TestMVCC_TxnReadOptionsShapeTheAnswer pins that a read carrying read
// options takes its limit in byte order over keys of different lengths,
// counts every match, drops values for keys-only and every key for
// count-only, and reads through the end of the keyspace for an open end.
func TestMVCC_TxnReadOptionsShapeTheAnswer(t *testing.T) {
	eng := newReadOptionsEngine(t)

	_, r := applyExtTxn(t, eng, 5, nil, [][]byte{
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{Limit: 2}),
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{Limit: 3, KeysOnly: true}),
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{CountOnly: true}),
		shapedOp(protocol.OpMVCCRange, "ab", "\x00", protocol.ReadOptions{OpenEnd: true}),
		shapedOp(protocol.OpMVCCRange, "b", "", protocol.ReadOptions{KeysOnly: true}),
	}, nil)
	if !r.Succeeded || len(r.Ops) != 5 {
		t.Fatalf("result = %+v, want five answers", r)
	}

	wantKeys(t, "limit 2", r.Ops[0], 4, "aa", "ab")
	if string(r.Ops[0].Kvs[0].Value) != "vaa" || string(r.Ops[0].Kvs[1].Value) != "vab" {
		t.Fatalf("limit 2 values = %q, %q", r.Ops[0].Kvs[0].Value, r.Ops[0].Kvs[1].Value)
	}
	wantKeys(t, "keys only", r.Ops[1], 4, "aa", "ab", "b")
	for _, kv := range r.Ops[1].Kvs {
		if len(kv.Value) != 0 {
			t.Fatalf("keys-only answer carries the value of %q", kv.Key)
		}
	}
	wantKeys(t, "count only", r.Ops[2], 4)
	wantKeys(t, "open end", r.Ops[3], 3, "ab", "b", "c")
	wantKeys(t, "keys-only get", r.Ops[4], 1, "b")
}

// TestMVCC_TxnReadOptionsCountStagedPuts pins that the puts a branch staged
// before a shaped read are matched with the stored keys before its limit is
// applied, and that a shaped get of a staged key answers it.
func TestMVCC_TxnReadOptionsCountStagedPuts(t *testing.T) {
	eng := newReadOptionsEngine(t)

	_, r := applyExtTxn(t, eng, 5, nil, [][]byte{
		extOp(t, protocol.OpMVCCPut, "a0", "v0", "", 0),
		extOp(t, protocol.OpMVCCPut, "zz", "vzz", "", 0),
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{Limit: 2}),
		shapedOp(protocol.OpMVCCRange, "a0", "", protocol.ReadOptions{KeysOnly: true}),
		shapedOp(protocol.OpMVCCRange, "c", "", protocol.ReadOptions{OpenEnd: true, Limit: 5}),
	}, nil)
	if !r.Succeeded || len(r.Ops) != 5 {
		t.Fatalf("result = %+v, want five answers", r)
	}
	wantKeys(t, "limit 2 after a staged put", r.Ops[2], 5, "a0", "aa")
	if string(r.Ops[2].Kvs[0].Value) != "v0" {
		t.Fatalf("staged key value = %q, want v0", r.Ops[2].Kvs[0].Value)
	}
	wantKeys(t, "get of a staged key", r.Ops[3], 1, "a0")
	wantKeys(t, "open end over a staged key", r.Ops[4], 2, "c", "zz")
}

// TestMVCC_TxnReadOptionsChargeTheShapedAnswer pins that the reply bound is
// charged on what a shaped read answers, not on what it matches: a
// count-only read, a keys-only read and a limit-1 read over more than the
// bound pass, a read answering every value is refused, and so is one whose
// answer is staged puts of the same branch.
func TestMVCC_TxnReadOptionsChargeTheShapedAnswer(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	big := bytes.Repeat([]byte("x"), 1<<20)
	entries := make([]sm.Entry, 0, 5)
	for i := 0; i < 5; i++ {
		entries = append(entries, mvccPutEntry(uint64(i+1), []byte{'k', byte('0' + i)}, big, 0))
	}
	// j: a small key sorting before every k, which a branch deletes.
	entries = append(entries, mvccPutEntry(6, []byte("j"), []byte("v"), 0))
	applyMVCCEntries(t, eng, entries)

	_, r := applyExtTxn(t, eng, 7, nil, [][]byte{
		shapedOp(protocol.OpMVCCRange, "k", "l", protocol.ReadOptions{CountOnly: true}),
		shapedOp(protocol.OpMVCCRange, "k", "l", protocol.ReadOptions{KeysOnly: true}),
		shapedOp(protocol.OpMVCCRange, "k", "l", protocol.ReadOptions{Limit: 1}),
	}, nil)
	if !r.Succeeded || len(r.Ops) != 3 {
		t.Fatalf("result = %+v, want three answers", r)
	}
	wantKeys(t, "count only", r.Ops[0], 5)
	wantKeys(t, "keys only", r.Ops[1], 5, "k0", "k1", "k2", "k3", "k4")
	wantKeys(t, "limit 1", r.Ops[2], 5, "k0")
	if len(r.Ops[2].Kvs[0].Value) != len(big) {
		t.Fatalf("limit 1 value = %d bytes, want %d", len(r.Ops[2].Kvs[0].Value), len(big))
	}

	before := mvccRevision(t, eng)
	cases := map[string][][]byte{
		"every stored value": {
			extOp(t, protocol.OpMVCCPut, "written", "v", "", 0),
			shapedOp(protocol.OpMVCCRange, "k", "", protocol.ReadOptions{OpenEnd: true}),
		},
		"staged values": {
			extOp(t, protocol.OpMVCCPut, "s0", string(big), "", 0),
			extOp(t, protocol.OpMVCCPut, "s1", string(big), "", 0),
			extOp(t, protocol.OpMVCCPut, "s2", string(big), "", 0),
			extOp(t, protocol.OpMVCCPut, "s3", string(big), "", 0),
			shapedOp(protocol.OpMVCCRange, "s", "t", protocol.ReadOptions{Limit: 4}),
		},
		// The delete removes j, so the limited read answers k0..k3, four
		// whole values: the charge must not count j in their place.
		"a key deleted before the read": {
			extOp(t, protocol.OpMVCCDelete, "j", "", "", 0),
			shapedOp(protocol.OpMVCCRange, "j", "l", protocol.ReadOptions{Limit: 4}),
		},
	}
	index := uint64(8)
	for name, ops := range cases {
		res, err := runExtTxnRaw(t, eng, index, nil, ops, nil)
		index++
		if err != nil {
			t.Fatalf("%s: transaction: %v", name, err)
		}
		if limit, _, ok := protocol.DecodeTxnReadRefusal(res.Data); !ok || limit != service.MaxReplyBytes {
			t.Fatalf("%s: result %q, want a read refusal at %d", name, res.Data[:min(len(res.Data), 16)], service.MaxReplyBytes)
		}
	}
	if got := mvccRevision(t, eng); got != before {
		t.Fatalf("revision = %d, want %d: a refused transaction wrote", got, before)
	}
}

// TestMVCC_TxnReadOptionsOpenEndDelete pins that a ranged delete carrying an
// open end removes every key from its key on, a key the branch staged
// before it included, and leaves the keys below it.
func TestMVCC_TxnReadOptionsOpenEndDelete(t *testing.T) {
	eng := newReadOptionsEngine(t)

	_, r := applyExtTxn(t, eng, 5, nil, [][]byte{
		extOp(t, protocol.OpMVCCPut, "zz", "vzz", "", 0),
		shapedOp(protocol.OpMVCCDelete, "b", "\x00", protocol.ReadOptions{OpenEnd: true}),
		shapedOp(protocol.OpMVCCRange, "a", "", protocol.ReadOptions{OpenEnd: true, KeysOnly: true}),
	}, nil)
	if !r.Succeeded || len(r.Ops) != 3 {
		t.Fatalf("result = %+v, want three answers", r)
	}
	if r.Ops[1].Deleted != 3 {
		t.Fatalf("open-end delete removed %d keys, want b, c and zz", r.Ops[1].Deleted)
	}
	wantKeys(t, "keys after the delete", r.Ops[2], 2, "aa", "ab")
}

// TestMVCC_TxnReadOptionsReadFaultIsFatal fails Update when a read a shaped
// read or open-end delete depends on fails, before anything is staged.
func TestMVCC_TxnReadOptionsReadFaultIsFatal(t *testing.T) {
	cases := map[string][][]byte{
		"shaped range":         {shapedOp(protocol.OpMVCCRange, "a", "c", protocol.ReadOptions{Limit: 1})},
		"shaped keys-only":     {shapedOp(protocol.OpMVCCRange, "a", "", protocol.ReadOptions{OpenEnd: true, KeysOnly: true})},
		"count-only":           {shapedOp(protocol.OpMVCCRange, "a", "c", protocol.ReadOptions{CountOnly: true})},
		"open-end delete":      {shapedOp(protocol.OpMVCCDelete, "a", "\x00", protocol.ReadOptions{OpenEnd: true})},
		"shaped staged values": {extOp(t, protocol.OpMVCCPut, "a0", "v", "", 0), shapedOp(protocol.OpMVCCRange, "a", "c", protocol.ReadOptions{})},
	}
	for name, ops := range cases {
		t.Run(name, func(t *testing.T) {
			stg := &mvccReadFaultStorage{Storage: newMemoryBacked(t)}
			eng := newTxnFaultEngine(t, stg)

			stg.armed = true
			_, err := runExtTxnRaw(t, eng, 10, nil, ops, nil)
			stg.armed = false

			if !errors.Is(err, errMVCCReadFault) {
				t.Fatalf("Update = %v, want the read fault propagated", err)
			}
		})
	}
}

// mvccReadFaultAfter is mvccReadFaultStorage failing every read after the
// first pass reads once armed, through the store and its batches alike.
type mvccReadFaultAfter struct {
	storage.Storage
	armed bool
	pass  int
}

func (s *mvccReadFaultAfter) fault() bool {
	if !s.armed {
		return false
	}
	if s.pass > 0 {
		s.pass--
		return false
	}
	return true
}

func (s *mvccReadFaultAfter) Get(key []byte) ([]byte, error) {
	if s.fault() {
		return nil, errMVCCReadFault
	}
	return s.Storage.Get(key)
}

func (s *mvccReadFaultAfter) Batch() storage.Batch {
	return &mvccReadFaultAfterBatch{Batch: s.Storage.Batch(), owner: s}
}

type mvccReadFaultAfterBatch struct {
	storage.Batch
	owner *mvccReadFaultAfter
}

func (b *mvccReadFaultAfterBatch) Get(key []byte) ([]byte, error) {
	if b.owner.fault() {
		return nil, errMVCCReadFault
	}
	return b.Batch.Get(key)
}

// TestMVCC_TxnReadOptionsEveryReadFaultIsFatal fails, in turn, each read a
// transaction of shaped reads makes, the value reads after the key scan
// included: each fault fails Update with it, and with no fault left the
// transaction answers.
func TestMVCC_TxnReadOptionsEveryReadFaultIsFatal(t *testing.T) {
	ops := [][]byte{
		extOp(t, protocol.OpMVCCPut, "a0", "v0", "", 0),
		shapedOp(protocol.OpMVCCRange, "a", "c", protocol.ReadOptions{Limit: 3}),
	}
	faults := 0
	for pass := 0; ; pass++ {
		if pass > 1000 {
			t.Fatal("the transaction still faults after 1000 reads")
		}
		stg := &mvccReadFaultAfter{Storage: newMemoryBacked(t)}
		eng := newTxnFaultEngine(t, stg)

		stg.armed, stg.pass = true, pass
		res, err := runExtTxnRaw(t, eng, 10, nil, ops, nil)
		stg.armed = false

		if err != nil {
			if !errors.Is(err, errMVCCReadFault) {
				t.Fatalf("read %d faulted: Update = %v, want the read fault propagated", pass, err)
			}
			faults++
			continue
		}
		r, derr := protocol.DecodeTxnResult(res.Data)
		if derr != nil {
			t.Fatalf("decode transaction result: %v", derr)
		}
		wantKeys(t, "the read with no fault", r.Ops[1], 3, "a", "a0", "b")
		break
	}
	if faults == 0 {
		t.Fatal("no read was faulted")
	}
}
