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
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// countingKV counts the reads and guarded writes a Book makes of a memKV.
type countingKV struct {
	*memKV
	gets, puts atomic.Int64
}

func (k *countingKV) Get(ctx context.Context, key string) ([]byte, bool, error) {
	k.gets.Add(1)
	return k.memKV.Get(ctx, key)
}

func (k *countingKV) PutIf(ctx context.Context, key string, expected, value []byte) (bool, error) {
	k.puts.Add(1)
	return k.memKV.PutIf(ctx, key, expected, value)
}

// A retry of a stored policy after its signer certificate expired is
// acknowledged with no guarded write: Advance and Claim both leave the
// stored bytes as they were, whether the retry is the same policy or the
// same policy signed again.
func TestBook_RetryAfterExpiryWritesNothing(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	platform := newCA(t, "cluster CA")
	now := trust(thumbprint(t, admin.Public()), tenantCA.pool, platform.pool)
	later := now
	later.At = testNow.Add(2 * time.Hour)

	ctx := context.Background()
	kv := &countingKV{memKV: newMemKV()}
	book := NewBook(kv, nil)
	platformDER := platform.issue(t, holder.Public())
	first := certified(t, holder, platformDER, unsigned(1))
	if err := book.Claim(ctx, first, now); err != nil {
		t.Fatalf("Claim while the certificate is valid: %v", err)
	}
	der := tenantCA.issue(t, holder.Public())
	second := certified(t, holder, der, unsigned(2, "node-d", "node-e", "node-f"))
	if err := book.Advance(ctx, second, now); err != nil {
		t.Fatalf("Advance while the certificate is valid: %v", err)
	}

	before, puts := kv.snapshot(), kv.puts.Load()
	retries := []struct {
		name string
		p    Policy
	}{
		{"same", second},
		{"signed again", certified(t, holder, der, unsigned(2, "node-d", "node-e", "node-f"))},
	}
	for _, r := range retries {
		if err := book.Advance(ctx, r.p, later); err != nil {
			t.Fatalf("Advance retry (%s) after expiry: %v", r.name, err)
		}
		if got := kv.puts.Load(); got != puts {
			t.Fatalf("Advance retry (%s) after expiry made %d guarded writes, want 0", r.name, got-puts)
		}
		if after := kv.snapshot(); !maps.EqualFunc(before, after, bytes.Equal) {
			t.Fatalf("Advance retry (%s) after expiry changed the stored bytes", r.name)
		}
	}

	// A Claim retry of the stored epoch 1 writes nothing either.
	solo := &countingKV{memKV: newMemKV()}
	soloBook := NewBook(solo, nil)
	if err := soloBook.Claim(ctx, first, now); err != nil {
		t.Fatalf("Claim (solo): %v", err)
	}
	soloBefore, soloPuts := solo.snapshot(), solo.puts.Load()
	for _, p := range []Policy{first, certified(t, holder, platformDER, unsigned(1))} {
		if err := soloBook.Claim(ctx, p, later); err != nil {
			t.Fatalf("Claim (solo) retry after expiry: %v", err)
		}
	}
	if got := solo.puts.Load(); got != soloPuts {
		t.Fatalf("Claim retries after expiry made %d guarded writes, want 0", got-soloPuts)
	}
	if after := solo.snapshot(); !maps.EqualFunc(soloBefore, after, bytes.Equal) {
		t.Fatalf("Claim retries after expiry changed the stored bytes")
	}
}

// A submitted policy that does not verify is refused with its *PolicyError
// before the store is read or written: an unsigned policy, a policy whose
// signature does not match, and one whose tenant is out of bounds.
func TestBook_InvalidPolicyRefusedBeforeStoreAccess(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	tampered := signed(t, admin, unsigned(2))
	tampered.Nodes = []string{"node-x", "node-y", "node-z"}
	longTenant := unsigned(1)
	longTenant.Tenant = strings.Repeat("t", 1<<16)

	ctx := context.Background()
	for _, c := range []struct {
		name  string
		write func(*Book) error
	}{
		{"Claim unsigned", func(b *Book) error { return b.Claim(ctx, unsigned(1), tr) }},
		{"Claim oversized tenant", func(b *Book) error { return b.Claim(ctx, longTenant, tr) }},
		{"Advance unsigned", func(b *Book) error { return b.Advance(ctx, unsigned(2), tr) }},
		{"Advance tampered", func(b *Book) error { return b.Advance(ctx, tampered, tr) }},
	} {
		kv := &countingKV{memKV: newMemKV()}
		var pe *PolicyError
		if err := c.write(NewBook(kv, nil)); !errors.As(err, &pe) {
			t.Fatalf("%s = %v (%T), want *PolicyError", c.name, err, err)
		}
		if g, p := kv.gets.Load(), kv.puts.Load(); g != 0 || p != 0 {
			t.Fatalf("%s read the store %d times and wrote it %d times, want 0", c.name, g, p)
		}
	}
}
