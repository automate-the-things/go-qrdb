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
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// A policy whose fields each pass their own bounds but whose record encodes
// over MaxEncodedLength is refused by Sign, Attach, Verify, Marshal and both
// Book writes, so the Book never stores a record Parse refuses; one that
// encodes to exactly MaxEncodedLength is stored and parses back (review
// finding #2603).
func TestPolicy_EncodedLengthBound(t *testing.T) {
	ctx := context.Background()
	// Ed25519 signatures have one length, so the record's length is exact.
	_, admin, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	sized := func(epoch uint64, pad int) Policy {
		p := unsigned(epoch)
		p.Nodes = nil
		p.Selector = map[string]string{"pad": strings.Repeat("v", pad)}
		for i := 0; i < 15; i++ {
			p.Selector[fmt.Sprintf("k%02d", i)] = strings.Repeat("v", MaxFieldLength)
		}
		return p
	}
	probe := signed(t, admin, sized(1, 0))
	raw, err := probe.Marshal()
	if err != nil {
		t.Fatalf("Marshal(probe): %v", err)
	}
	pad := MaxEncodedLength - len(raw)
	if pad <= 0 || pad >= MaxFieldLength {
		t.Fatalf("padding %d does not fit one selector value", pad)
	}

	t.Run("at the limit", func(t *testing.T) {
		p := signed(t, admin, sized(1, pad))
		raw, err := p.Marshal()
		if err != nil || len(raw) != MaxEncodedLength {
			t.Fatalf("Marshal = %d bytes, %v; want %d", len(raw), err, MaxEncodedLength)
		}
		if _, err := Parse(raw); err != nil {
			t.Fatalf("Parse: %v", err)
		}
		book := NewBook(newMemKV(), nil)
		if err := book.Claim(ctx, p, tr); err != nil {
			t.Fatalf("Claim: %v", err)
		}
	})

	t.Run("one byte over", func(t *testing.T) {
		_, err := Sign(admin, sized(1, pad+1))
		requireReason(t, err, barrierinit.ReasonMalformed)

		for _, epoch := range []uint64{1, 2} {
			// Signed by hand, around Sign.
			p, err := ForSigner(sized(epoch, pad+1), admin.Public())
			if err != nil {
				t.Fatalf("ForSigner: %v", err)
			}
			sig, err := mtls.SignNonce(admin, p.Message())
			if err != nil {
				t.Fatalf("SignNonce: %v", err)
			}
			_, err = Attach(p, sig)
			requireReason(t, err, barrierinit.ReasonMalformed)
			p.Signature = sig
			_, err = p.Marshal()
			requireReason(t, err, barrierinit.ReasonMalformed)
			requireReason(t, Verify(p, tr), barrierinit.ReasonMalformed)

			kv := newMemKV()
			book := NewBook(kv, nil)
			if epoch == 1 {
				requireReason(t, book.Claim(ctx, p, tr), barrierinit.ReasonMalformed)
				if len(kv.m) != 0 {
					t.Fatalf("refused Claim stored %d records", len(kv.m))
				}
				continue
			}
			if err := book.Claim(ctx, probe, tr); err != nil {
				t.Fatalf("Claim: %v", err)
			}
			requireReason(t, book.Advance(ctx, p, tr), barrierinit.ReasonMalformed)
			if cur, _, _ := book.Current(ctx, "acme", tr); cur.Epoch != 1 {
				t.Fatalf("refused Advance moved the record to epoch %d", cur.Epoch)
			}
		}
	})
}
