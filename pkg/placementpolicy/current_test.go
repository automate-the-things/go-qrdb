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
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// Current returns a stored policy only once it verifies against the tenant's
// trust: a record whose node set was changed, whose signature is missing, or
// whose algorithm the cluster no longer allows is a typed refusal, never a
// policy placement could follow.
func TestBook_CurrentVerifiesTheStoredPolicy(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	stored := signed(t, admin, unsigned(1))

	store := func(t *testing.T, p Policy) *Book {
		t.Helper()
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		kv := newMemKV()
		kv.m[Prefix+"acme"] = raw
		return NewBook(kv, nil)
	}
	refused := func(t *testing.T, book *Book, trust Trust, reason barrierinit.Reason) {
		t.Helper()
		got, found, err := book.Current(ctx, "acme", trust)
		var bad *CorruptRecordError
		if !errors.As(err, &bad) || bad.Reason == "" {
			t.Fatalf("Current = %+v, %v, %v; want *CorruptRecordError", got, found, err)
		}
		if found || got.Epoch != 0 || got.Nodes != nil {
			t.Fatalf("Current returned %+v, found %v alongside its refusal", got, found)
		}
		requireReason(t, err, reason)
	}

	t.Run("verified record", func(t *testing.T) {
		got, found, err := store(t, stored).Current(ctx, "acme", tr)
		if err != nil || !found || got.Epoch != 1 {
			t.Fatalf("Current = %+v, %v, %v; want epoch 1", got, found, err)
		}
	})
	t.Run("node set changed", func(t *testing.T) {
		tampered := stored
		tampered.Nodes = []string{"node-a", "node-b", "node-evil"}
		refused(t, store(t, tampered), tr, barrierinit.ReasonBadSignature)
	})
	t.Run("signature missing", func(t *testing.T) {
		unsignedRecord := stored
		unsignedRecord.Signature = nil
		refused(t, store(t, unsignedRecord), tr, barrierinit.ReasonMalformed)
	})
	t.Run("algorithm no longer allowed", func(t *testing.T) {
		narrowed := tr
		narrowed.Algorithms = []Algorithm{AlgorithmEd25519}
		refused(t, store(t, stored), narrowed, ReasonAlgorithmRefused)
	})
	t.Run("another signer", func(t *testing.T) {
		other := trust(thumbprint(t, newKey(t).Public()), nil, nil)
		refused(t, store(t, stored), other, barrierinit.ReasonWrongSigner)
	})
}
