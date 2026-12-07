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

package database

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// TestKVCatalog_GenerationGateHoldsNumbering pins that a create on a cluster
// that has not activated database-generation writes a record with no
// generation field and no counter key, so a member from before the feature
// reads and rewrites exactly what it wrote; once the gate opens, creates are
// numbered from 1.
func TestKVCatalog_GenerationGateHoldsNumbering(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	active := false
	cat.SetGenerationGate(func() error {
		if active {
			return nil
		}
		return errors.New("database-generation not active")
	})

	if g := createGeneration(t, cat, "acme", "orders", "i1"); g != 0 {
		t.Fatalf("gated create: generation = %d, want 0", g)
	}
	raw, err := system.Get(ctx, CatalogKey("acme", "orders"))
	if err != nil || raw == nil {
		t.Fatalf("gated create: record = %q, %v", raw, err)
	}
	if bytes.Contains(raw, []byte(`"generation"`)) {
		t.Fatalf("gated create wrote a generation field: %s", raw)
	}
	if v, _ := system.Get(ctx, catalogGenerationKey("acme", "orders")); v != nil {
		t.Fatalf("gated create wrote the generation counter: %x", v)
	}

	dropGeneration(t, cat, "acme", "orders", "i1")
	active = true
	if g := createGeneration(t, cat, "acme", "orders", "i2"); g != 1 {
		t.Fatalf("create after activation: generation = %d, want 1", g)
	}
	if v, _ := system.Get(ctx, catalogGenerationKey("acme", "orders")); v == nil {
		t.Fatal("create after activation wrote no generation counter")
	}
}
