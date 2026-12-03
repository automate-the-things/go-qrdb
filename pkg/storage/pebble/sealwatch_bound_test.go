package pebble_test

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// openOnBarrier opens a store at dir over the at-rest filesystem of b.
func openOnBarrier(t *testing.T, b *seal.StorageBarrier, dir string) *pebblestore.PebbleStorage {
	t.Helper()
	cfg := pebblestore.DefaultConfig(dir)
	cfg.FS = pebblestore.WrapVFS(vfs.Default, atrest.New(b).Wrap)
	s, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func wantAdmissionRefused(t *testing.T, what string, err error, released bool) {
	t.Helper()
	var refused *pebblestore.AdmissionError
	if !errors.As(err, &refused) {
		t.Fatalf("%s = %v; want an *AdmissionError", what, err)
	}
	if refused.Released != released || refused.Foreign == released {
		t.Fatalf("%s = %+v; want released=%v", what, refused, released)
	}
}

// A store refuses an admission another store issued over another barrier:
// for reads and commits, before and after it seals, and after the issuing
// operation's Done. The foreign admission never serves the store's data.
func TestAdmission_ForeignAdmissionIsRefusedForReadsAndCommits(t *testing.T) {
	ba, bb := newRealSealBarrier(t), newRealSealBarrier(t)
	sa := openOnBarrier(t, ba, t.TempDir())
	t.Cleanup(func() { _ = sa.Close() })
	sb := openOnBarrier(t, bb, t.TempDir())
	t.Cleanup(func() { _ = sb.Close() })
	if err := sb.Set([]byte("k"), []byte("b-secret")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	admA, err := sa.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	viewB := sb.Admitted(admA)

	check := func(when string) {
		t.Helper()
		v, err := viewB.Get([]byte("k"))
		if v != nil {
			t.Fatalf("Get %s served %q through a foreign admission", when, v)
		}
		wantAdmissionRefused(t, "Get "+when, err, false)
		wantAdmissionRefused(t, "Set "+when, viewB.Set([]byte("k2"), []byte("v")), false)
		batch := sb.Batch()
		defer func() { _ = batch.Close() }()
		if err := batch.Set([]byte("k3"), []byte("v")); err != nil {
			t.Fatalf("batch Set: %v", err)
		}
		wantAdmissionRefused(t, "Commit "+when, admA.Commit(batch), false)
	}
	check("before B seals")

	if err := bb.Seal(); err != nil {
		t.Fatalf("Seal B: %v", err)
	}
	check("after B sealed")
	admA.Done()
	check("after A's Done")
}

// An admission already Done commits nothing: a fresh batch committed under
// it, before and after the seal that its Done let complete, is refused and
// never reaches the WAL.
func TestAdmission_CommitAfterDoneIsRefusedAndNeverWritten(t *testing.T) {
	b := newRealSealBarrier(t)
	dir := t.TempDir()
	s := openOnBarrier(t, b, dir)
	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	adm, err := s.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	adm.Done()

	commitFresh := func(key string) error {
		batch := s.Batch()
		defer func() { _ = batch.Close() }()
		if err := batch.Set([]byte(key), []byte("late")); err != nil {
			t.Fatalf("batch Set: %v", err)
		}
		return adm.Commit(batch)
	}
	wantAdmissionRefused(t, "Commit after Done", commitFresh("late-1"), true)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	wantAdmissionRefused(t, "Commit after Done and seal", commitFresh("late-2"), true)
	var sealed *pebblestore.SealedError
	if _, err := s.Admitted(adm).Get([]byte("k")); !errors.As(err, &sealed) {
		t.Fatalf("a released admission's view Get after seal = %v; want the public *SealedError", err)
	}

	ctx := context.Background()
	if err := b.Unseal(ctx, seal.MustCredentials(ctx, []byte(barrierSealPassphrase))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened := openOnBarrier(t, b, dir)
	t.Cleanup(func() { _ = reopened.Close() })
	if v, err := reopened.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get k after reopen = %q, %v", v, err)
	}
	for _, key := range []string{"late-1", "late-2"} {
		var missing *storage.KeyNotFoundError
		v, err := reopened.Get([]byte(key))
		if v != nil || (err != nil && !errors.Is(err, storage.ErrKeyNotFound) && !errors.As(err, &missing)) {
			t.Fatalf("Get %s after reopen = %q, %v; want not found", key, v, err)
		}
	}
}
