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

package placementpolicy

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// A retry that matches a stored record whose signature does not verify is not
// acknowledged: Claim, Advance and an Advance that lost its race report
// *CorruptRecordError and leave the record as it was, since every reader
// refuses it (review finding #2603).
func TestBook_RetryOverUnverifiedRecordRefused(t *testing.T) {
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	ca := newCA(t, "acme CA")
	cert := ca.issue(t, holder.Public())
	tr := trust(thumbprint(t, admin.Public()), ca.pool, nil)
	first := signed(t, admin, unsigned(1))
	second := certified(t, holder, cert, unsigned(2, "node-b"))
	// tampered encodes p with a signature that no longer verifies.
	tampered := func(t *testing.T, p Policy) []byte {
		t.Helper()
		p.Signature = bytes.Clone(p.Signature)
		p.Signature[len(p.Signature)-1] ^= 0xff
		raw, err := p.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		return raw
	}
	requireCorrupt := func(t *testing.T, err error, kv *memKV, want []byte) {
		t.Helper()
		var bad *CorruptRecordError
		if !errors.As(err, &bad) || bad.Key != Prefix+"acme" {
			t.Fatalf("retry = %v, want *CorruptRecordError", err)
		}
		requireReason(t, errors.Unwrap(err), barrierinit.ReasonBadSignature)
		if !bytes.Equal(kv.m[Prefix+"acme"], want) {
			t.Fatal("refused retry changed the record")
		}
	}

	t.Run("claim retry", func(t *testing.T) {
		kv := newMemKV()
		stored := tampered(t, first)
		kv.m[Prefix+"acme"] = stored
		retry := unsigned(1)
		retry.IssuedAt--
		requireCorrupt(t, NewBook(kv, nil).Claim(ctx, signed(t, admin, retry), tr), kv, stored)
	})
	t.Run("advance retry", func(t *testing.T) {
		kv := newMemKV()
		stored := tampered(t, second)
		kv.m[Prefix+"acme"] = stored
		requireCorrupt(t, NewBook(kv, nil).Advance(ctx, second, tr), kv, stored)
	})
	t.Run("advance lost race", func(t *testing.T) {
		kv := newMemKV()
		if err := NewBook(kv, nil).Claim(ctx, first, tr); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		rival := tampered(t, second)
		fk := &faultKV{memKV: kv, beforePut: func(m *memKV) { m.m[Prefix+"acme"] = rival }}
		requireCorrupt(t, NewBook(fk, nil).Advance(ctx, second, tr), kv, rival)
	})
	t.Run("verified retry still succeeds", func(t *testing.T) {
		kv := newMemKV()
		book := NewBook(kv, nil)
		if err := book.Claim(ctx, first, tr); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if err := book.Advance(ctx, second, tr); err != nil {
			t.Fatalf("Advance: %v", err)
		}
		if err := book.Advance(ctx, second, tr); err != nil {
			t.Fatalf("Advance retry: %v", err)
		}
	})
}
