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

// TestKVVectorStorage_CommitRecordHoldsTheWritesOwnVersion: a write made
// under WithCommitRecord records one commit and the version that commit
// produced (the previous generation plus one, same incarnation), and a later
// write by another writer does not change the record.
func TestKVVectorStorage_CommitRecordHoldsTheWritesOwnVersion(t *testing.T) {
	ctx := context.Background()
	mem := kvstoretest.NewGuardedMemoryStore()
	a := newKVStorage(t, mem)
	b := newKVStorage(t, mem)
	if err := a.CreateNamespace(ctx, &NamespaceInfo{Name: "ns", Dimension: 2}); err != nil {
		t.Fatal(err)
	}
	if err := a.UpsertVector(ctx, "ns", kvVec(1, nil)); err != nil {
		t.Fatal(err)
	}
	before, err := a.Version(ctx, "ns")
	if err != nil {
		t.Fatal(err)
	}

	rec := &CommitRecord{}
	if err := a.UpsertVector(WithCommitRecord(ctx, rec), "ns", kvVec(2, nil)); err != nil {
		t.Fatal(err)
	}
	if err := b.UpsertVector(ctx, "ns", kvVec(3, nil)); err != nil {
		t.Fatal(err)
	}
	if rec.Commits != 1 {
		t.Fatalf("Commits = %d, want 1", rec.Commits)
	}
	if rec.Version.Generation != before.Generation+1 || rec.Version.Incarnation != before.Incarnation {
		t.Fatalf("recorded version = %+v, want generation %d of incarnation %x", rec.Version, before.Generation+1, before.Incarnation)
	}
	latest, err := a.Version(ctx, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Generation != rec.Version.Generation+1 {
		t.Fatalf("latest generation = %d, want the other writer's %d", latest.Generation, rec.Version.Generation+1)
	}

	// A write without a record leaves no trace anywhere.
	if commitRecordFrom(ctx) != nil {
		t.Fatal("plain context carries a commit record")
	}
}
