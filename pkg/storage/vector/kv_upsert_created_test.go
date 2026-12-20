// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package vector

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// TestKVVectorStorage_CheckedCreatedReportsTheCommittedState: the created
// flag comes from the state the guarded commit wrote over, so a replica that
// stores the same ID between this writer's version read and its commit makes
// this writer report a replace, not a second create.
func TestKVVectorStorage_CheckedCreatedReportsTheCommittedState(t *testing.T) {
	ctx := context.Background()
	mem := kvstoretest.NewGuardedMemoryStore()
	a := newKVStorage(t, mem)
	hook := &genHookKV{GuardedMemoryStore: mem}
	b := newKVStorage(t, hook)
	if err := a.CreateNamespace(ctx, &NamespaceInfo{Name: "ns", Dimension: 2}); err != nil {
		t.Fatal(err)
	}

	created, err := a.UpsertVectorCheckedCreated(ctx, "ns", kvVec(1, nil), nil)
	if err != nil || !created {
		t.Fatalf("first upsert of 1 = (%v, %v), want (true, nil)", created, err)
	}
	created, err = a.UpsertVectorCheckedCreated(ctx, "ns", kvVec(1, nil), nil)
	if err != nil || created {
		t.Fatalf("second upsert of 1 = (%v, %v), want (false, nil)", created, err)
	}

	hook.onGen = func() {
		if err := a.UpsertVector(ctx, "ns", kvVec(9, nil)); err != nil {
			t.Fatalf("racing upsert: %v", err)
		}
	}
	created, err = b.UpsertVectorCheckedCreated(ctx, "ns", kvVec(9, nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	if created {
		t.Fatal("upsert of 9 after a replica stored 9 reports created")
	}
}
