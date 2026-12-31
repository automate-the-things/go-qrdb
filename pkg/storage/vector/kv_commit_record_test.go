// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
