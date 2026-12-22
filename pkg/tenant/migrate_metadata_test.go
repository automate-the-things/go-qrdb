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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// seedTenantMeta writes a raw TenantInfo record under the metadata prefix.
func seedTenantMeta(t *testing.T, store seal.StorageBackend, id string) {
	t.Helper()
	if err := store.Put(context.Background(), metadataPrefix+id, []byte(`{"id":"`+id+`","name":"`+id+`"}`)); err != nil {
		t.Fatalf("seed %s: %v", id, err)
	}
}

// TestMigrateMetadata_CopiesAbsentRecords verifies that records present in the
// source but absent from the destination are copied and counted.
func TestMigrateMetadata_CopiesAbsentRecords(t *testing.T) {
	src := seal.NewMemoryBackend()
	dst := seal.NewMemoryBackend()
	seedTenantMeta(t, src, "t1")
	seedTenantMeta(t, src, "t2")

	n, err := MigrateMetadata(context.Background(), src, dst, testLogger())
	if err != nil {
		t.Fatalf("MigrateMetadata: %v", err)
	}
	if n != 2 {
		t.Fatalf("migrated = %d, want 2", n)
	}
	for _, id := range []string{"t1", "t2"} {
		if _, gerr := dst.Get(context.Background(), metadataPrefix+id); gerr != nil {
			t.Fatalf("dst missing %s: %v", id, gerr)
		}
	}
}

// TestMigrateMetadata_EmptySourceNoop verifies the fresh-cluster case where the
// source holds no tenant metadata: nothing is migrated.
func TestMigrateMetadata_EmptySourceNoop(t *testing.T) {
	src := seal.NewMemoryBackend()
	dst := seal.NewMemoryBackend()

	n, err := MigrateMetadata(context.Background(), src, dst, testLogger())
	if err != nil {
		t.Fatalf("MigrateMetadata: %v", err)
	}
	if n != 0 {
		t.Fatalf("migrated = %d, want 0", n)
	}
}

// TestMigrateMetadata_SkipsExistingRecords verifies records already present in
// the destination are left untouched and not recounted.
func TestMigrateMetadata_SkipsExistingRecords(t *testing.T) {
	src := seal.NewMemoryBackend()
	dst := seal.NewMemoryBackend()
	seedTenantMeta(t, src, "t1")
	seedTenantMeta(t, src, "t2")
	// t1 already exists in dst with a distinct value that must survive.
	if err := dst.Put(context.Background(), metadataPrefix+"t1", []byte(`{"id":"t1","name":"existing"}`)); err != nil {
		t.Fatalf("seed dst t1: %v", err)
	}

	n, err := MigrateMetadata(context.Background(), src, dst, testLogger())
	if err != nil {
		t.Fatalf("MigrateMetadata: %v", err)
	}
	if n != 1 {
		t.Fatalf("migrated = %d, want 1 (only t2)", n)
	}
	got, gerr := dst.Get(context.Background(), metadataPrefix+"t1")
	if gerr != nil {
		t.Fatalf("dst get t1: %v", gerr)
	}
	if string(got) != `{"id":"t1","name":"existing"}` {
		t.Fatalf("t1 overwritten: %s", got)
	}
}

// TestMigrateMetadata_NilStore verifies nil source or destination is rejected.
func TestMigrateMetadata_NilStore(t *testing.T) {
	if _, err := MigrateMetadata(context.Background(), nil, seal.NewMemoryBackend(), testLogger()); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nil src: got %v, want ErrNilStore", err)
	}
	if _, err := MigrateMetadata(context.Background(), seal.NewMemoryBackend(), nil, testLogger()); !errors.Is(err, ErrNilStore) {
		t.Fatalf("nil dst: got %v, want ErrNilStore", err)
	}
}

// TestMigrateMetadata_SourceListError surfaces a source List failure as a
// StoreError so the caller can log it.
func TestMigrateMetadata_SourceListError(t *testing.T) {
	src := &failingBackend{inner: seal.NewMemoryBackend(), failLst: true}
	dst := seal.NewMemoryBackend()

	n, err := MigrateMetadata(context.Background(), src, dst, testLogger())
	if err == nil {
		t.Fatal("expected error on source list failure")
	}
	var se *StoreError
	if !errors.As(err, &se) {
		t.Fatalf("got %T, want *StoreError", err)
	}
	if n != 0 {
		t.Fatalf("migrated = %d, want 0", n)
	}
}

// TestMigrateMetadata_WriteFailureNonFatal verifies a destination write failure
// is logged and skipped (non-fatal) rather than aborting the migration.
func TestMigrateMetadata_WriteFailureNonFatal(t *testing.T) {
	src := seal.NewMemoryBackend()
	seedTenantMeta(t, src, "t1")
	dst := &failingBackend{inner: seal.NewMemoryBackend(), failPut: true}

	n, err := MigrateMetadata(context.Background(), src, dst, testLogger())
	if err != nil {
		t.Fatalf("MigrateMetadata returned fatal error: %v", err)
	}
	if n != 0 {
		t.Fatalf("migrated = %d, want 0 (write failed)", n)
	}
}

// vanishingSource lists a record that is gone by the time it is read, as a
// record deleted between the listing and the read is.
type vanishingSource struct {
	*seal.MemoryBackend
	gone string
}

func (v *vanishingSource) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := v.MemoryBackend.List(ctx, prefix)
	return append(keys, v.gone), err
}

// TestMigrateMetadata_UnreadableRecordsSkipped verifies a record the source
// lists but no longer holds, a source record that cannot be read, and one
// whose destination cannot be read are each skipped, not migrated, while the
// migration itself carries on without a fatal error.
func TestMigrateMetadata_UnreadableRecordsSkipped(t *testing.T) {
	ctx := context.Background()

	t.Run("vanished source record", func(t *testing.T) {
		src := &vanishingSource{MemoryBackend: seal.NewMemoryBackend(), gone: metadataPrefix + "gone"}
		seedTenantMeta(t, src, "t1")
		dst := seal.NewMemoryBackend()
		n, err := MigrateMetadata(ctx, src, dst, testLogger())
		if err != nil || n != 1 {
			t.Fatalf("MigrateMetadata = %d, %v; want 1 migrated, the vanished record skipped", n, err)
		}
		if _, err := dst.Get(ctx, metadataPrefix+"gone"); !errors.Is(err, seal.ErrSecretNotFound) {
			t.Fatalf("vanished record in the destination: %v", err)
		}
	})

	t.Run("source read fails", func(t *testing.T) {
		inner := seal.NewMemoryBackend()
		seedTenantMeta(t, inner, "t1")
		dst := seal.NewMemoryBackend()
		n, err := MigrateMetadata(ctx, &failingBackend{inner: inner, failGet: true}, dst, testLogger())
		if err != nil || n != 0 {
			t.Fatalf("MigrateMetadata = %d, %v; want 0 migrated and no fatal error", n, err)
		}
		if keys, _ := dst.List(ctx, metadataPrefix); len(keys) != 0 {
			t.Fatalf("destination holds %v after an unreadable source record", keys)
		}
	})

	t.Run("destination read fails", func(t *testing.T) {
		src := seal.NewMemoryBackend()
		seedTenantMeta(t, src, "t1")
		inner := seal.NewMemoryBackend()
		n, err := MigrateMetadata(ctx, src, &failingBackend{inner: inner, failGet: true}, testLogger())
		if err != nil || n != 0 {
			t.Fatalf("MigrateMetadata = %d, %v; want 0 migrated and no fatal error", n, err)
		}
		if keys, _ := inner.List(ctx, metadataPrefix); len(keys) != 0 {
			t.Fatalf("destination written to %v over a failed existence read", keys)
		}
	})
}

// TestMigrateMetadata_NilLoggerDefaults verifies a nil logger is tolerated.
func TestMigrateMetadata_NilLoggerDefaults(t *testing.T) {
	src := seal.NewMemoryBackend()
	dst := seal.NewMemoryBackend()
	seedTenantMeta(t, src, "t1")

	n, err := MigrateMetadata(context.Background(), src, dst, nil)
	if err != nil {
		t.Fatalf("MigrateMetadata: %v", err)
	}
	if n != 1 {
		t.Fatalf("migrated = %d, want 1", n)
	}
}
