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
	"fmt"
	"sync"
	"testing"
)

// Of several policies racing to be the tenant's next epoch, exactly one is
// recorded and every other is told which epoch won.
func TestAdvance_ConcurrentOneWins(t *testing.T) {
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	ca := newCA(t, "acme CA")
	cert := ca.issue(t, holder.Public())
	tr := trust(thumbprint(t, admin.Public()), ca.pool, nil)
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	const rivals = 8
	policies := make([]Policy, rivals)
	for i := range policies {
		policies[i] = certified(t, holder, cert, unsigned(2, fmt.Sprintf("node-%d", i)))
	}
	errs := make([]error, rivals)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range policies {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = book.Advance(ctx, policies[i], tr)
		}(i)
	}
	close(start)
	wg.Wait()

	winner := -1
	for i, err := range errs {
		if err == nil {
			if winner >= 0 {
				t.Fatalf("rivals %d and %d both advanced", winner, i)
			}
			winner = i
			continue
		}
		var conflict *EpochConflictError
		if !errors.As(err, &conflict) || conflict.Current != 2 {
			t.Fatalf("rival %d: %v, want *EpochConflictError at epoch 2", i, err)
		}
	}
	if winner < 0 {
		t.Fatal("no rival advanced")
	}
	cur, found, err := book.Current(ctx, "acme", tr)
	if err != nil || !found || !bytes.Equal(cur.Message(), policies[winner].Message()) {
		t.Fatalf("Current = %+v, %v, %v; want rival %d", cur, found, err, winner)
	}
}

// A policy for an epoch the tenant has passed, or one it has not reached, is
// refused and the current policy stays.
func TestAdvance_OlderEpochRefused(t *testing.T) {
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	ca := newCA(t, "acme CA")
	cert := ca.issue(t, holder.Public())
	tr := trust(thumbprint(t, admin.Public()), ca.pool, nil)
	book := NewBook(newMemKV(), nil)

	var conflict *EpochConflictError
	if err := book.Advance(ctx, certified(t, holder, cert, unsigned(2)), tr); !errors.As(err, &conflict) || conflict.Current != 0 {
		t.Fatalf("Advance with no policy = %v, want *EpochConflictError at 0", err)
	}
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	second := certified(t, holder, cert, unsigned(2, "node-b"))
	third := certified(t, holder, cert, unsigned(3, "node-c"))
	for _, p := range []Policy{second, third} {
		if err := book.Advance(ctx, p, tr); err != nil {
			t.Fatalf("Advance(%d): %v", p.Epoch, err)
		}
	}

	// A replay of the epoch-2 policy, and a rival one, rewind nothing.
	for _, p := range []Policy{second, certified(t, holder, cert, unsigned(2, "node-evil"))} {
		if err := book.Advance(ctx, p, tr); !errors.As(err, &conflict) || conflict.Current != 3 {
			t.Fatalf("Advance(older epoch) = %v, want *EpochConflictError at 3", err)
		}
	}
	// Epoch 1 is never advanced to, and a skipped epoch is refused.
	if err := book.Advance(ctx, signed(t, admin, unsigned(1)), tr); !errors.As(err, &conflict) {
		t.Fatalf("Advance(epoch 1) = %v, want *EpochConflictError", err)
	}
	if err := book.Advance(ctx, certified(t, holder, cert, unsigned(5)), tr); !errors.As(err, &conflict) || conflict.Current != 3 {
		t.Fatalf("Advance(skipped epoch) = %v, want *EpochConflictError at 3", err)
	}
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err == nil {
		t.Fatal("Claim over a later epoch succeeded")
	}
	// A retry of the current policy, signed again, succeeds.
	if err := book.Advance(ctx, certified(t, holder, cert, unsigned(3, "node-c")), tr); err != nil {
		t.Fatalf("Advance retry: %v", err)
	}
	cur, _, err := book.Current(ctx, "acme", tr)
	if err != nil || !bytes.Equal(cur.Message(), third.Message()) {
		t.Fatalf("Current = %+v, %v; want epoch 3", cur, err)
	}
}

// A book whose feature is not active records nothing.
func TestBook_InactiveRefuses(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	inactive := errors.New("serving-set-placement not active")
	book := NewBook(newMemKV(), func() error { return inactive })
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); !errors.Is(err, inactive) {
		t.Fatalf("Claim = %v, want the activation refusal", err)
	}
	if _, found, _ := book.Current(ctx, "acme", tr); found {
		t.Fatal("inactive Claim stored a policy")
	}
}

// Parse never panics, and what it accepts re-encodes to the same signed
// message.
func FuzzParse(f *testing.F) {
	admin := newKey(f)
	seed, err := signed(f, admin, unsigned(1)).Marshal()
	if err != nil {
		f.Fatalf("Marshal: %v", err)
	}
	f.Add(seed)
	f.Add([]byte(`{"tenant":"acme","epoch":1,"selector":{"zone":"a"},"spread":["rack"]}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := Parse(raw)
		if err != nil {
			var pe *PolicyError
			if !errors.As(err, &pe) {
				t.Fatalf("Parse error %T, want *PolicyError", err)
			}
			return
		}
		_ = p.wellFormed(true)
		again, err := p.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		q, err := Parse(again)
		if err != nil {
			t.Fatalf("Parse(Marshal(p)): %v", err)
		}
		if !bytes.Equal(p.Message(), q.Message()) {
			t.Fatal("round trip changed the signed message")
		}
	})
}
