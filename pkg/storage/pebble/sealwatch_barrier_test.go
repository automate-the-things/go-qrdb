package pebble_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

const barrierSealPassphrase = "pebble-admitted-reader-passphrase"

// newRealSealBarrier returns an initialised, unsealed software barrier.
func newRealSealBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	return newRealSealBarrierDrain(t, time.Minute)
}

// newRealSealBarrierDrain is newRealSealBarrier with the seal's drain bounded
// by drain; a negative drain seals without waiting.
func newRealSealBarrierDrain(t *testing.T, drain time.Duration) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(barrierSealPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	cfg := seal.BarrierConfig{RootKeyPath: "pebble-admitted-root-key", SealDrainTimeout: drain}
	b, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(), cfg, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte(barrierSealPassphrase))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// A seal through the real barrier, over the encrypted filesystem, refuses
// every public read from the moment its gate closes, while work the store
// admitted before the close reads through its admission and finishes; the
// seal completes only after that work's Done.
func TestPebbleStorage_RealSealRefusesPublicReadsWhileAdmittedWorkCompletes(t *testing.T) {
	b := newRealSealBarrier(t)
	cfg := pebblestore.DefaultConfig(t.TempDir())
	cfg.FS = pebblestore.WrapVFS(vfs.Default, atrest.New(b).Wrap)
	s, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	adm, err := pebblestore.AdmitForTest(s)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)

	sealed := make(chan error, 1)
	go func() { sealed <- b.Seal() }()
	for !b.Quiesce().Closed() {
		runtime.Gosched()
	}

	var refused *pebblestore.SealedError
	if v, err := s.Get([]byte("k")); !errors.As(err, &refused) || v != nil {
		t.Fatalf("public Get while sealing = %q, %v; want a *SealedError", v, err)
	}
	if keys, err := s.List([]byte("k")); !errors.As(err, &refused) || keys != nil {
		t.Fatalf("public List while sealing = %q, %v; want a *SealedError", keys, err)
	}

	if v, err := view.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("admitted Get while sealing = %q, %v; want v", v, err)
	}
	if keys, err := view.List([]byte("k")); err != nil || len(keys) != 1 {
		t.Fatalf("admitted List while sealing = %q, %v; want one key", keys, err)
	}
	select {
	case err := <-sealed:
		t.Fatalf("Seal returned %v with admitted work in flight", err)
	default:
	}
	if b.IsSealed() {
		t.Fatal("the barrier sealed with admitted work in flight")
	}

	adm.Done()
	if err := <-sealed; err != nil {
		t.Fatalf("Seal = %v", err)
	}
	if _, err := view.Get([]byte("k")); !errors.As(err, &refused) {
		t.Fatalf("admitted view Get after Done and seal = %v; want a *SealedError", err)
	}
}

// A seal whose drain runs out seals the barrier with admissions still live.
// Those admissions pass a gate that is only closing, never a sealed barrier:
// their batch commits and their views' writes are refused with the barrier's
// *SealedError, and nothing they carried reaches the database.
func TestPebbleStorage_AdmittedWritesRefusedAfterDrainTimeoutSeal(t *testing.T) {
	b := newRealSealBarrierDrain(t, -1)
	cfg := pebblestore.DefaultConfig(t.TempDir())
	cfg.FS = pebblestore.WrapVFS(vfs.Default, atrest.New(b).Wrap)
	s, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	adm, err := pebblestore.AdmitForTest(s)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)
	batch := view.Batch()
	defer func() { _ = batch.Close() }()
	if err := batch.Set([]byte("batched"), []byte("1")); err != nil {
		t.Fatalf("batch Set: %v", err)
	}

	if err := b.Seal(); err == nil {
		t.Fatal("Seal with an admission live and no drain wait = nil; want a drain timeout")
	}
	if !b.IsSealed() {
		t.Fatal("the barrier is not sealed after a drain timeout")
	}

	var refused *pebblestore.SealedError
	if err := batch.Commit(); !errors.As(err, &refused) {
		t.Fatalf("admitted Commit on a sealed barrier = %v; want a *SealedError", err)
	}
	if err := view.Set([]byte("viewed"), []byte("1")); !errors.As(err, &refused) {
		t.Fatalf("admitted view Set on a sealed barrier = %v; want a *SealedError", err)
	}
	adm.Done()

	ctx := context.Background()
	if err := b.Unseal(ctx, seal.MustCredentials(ctx, []byte(barrierSealPassphrase))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if v, err := s.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get k after unseal = %q, %v; want v", v, err)
	}
	for _, k := range []string{"batched", "viewed"} {
		if v, err := s.Get([]byte(k)); err != nil || v != nil {
			t.Fatalf("Get %s after unseal = %q, %v; want nothing: the refused write reached the database", k, v, err)
		}
	}
}

// TestPebbleStorage_AdmittedDecisionReadsRefusedAfterDrainTimeoutSeal: once a
// drain timeout seals the barrier with an admission live, CompareAndSwap and
// an unbounded DeleteRange on the admitted view refuse alike whatever the
// store holds, so neither answers whether a key exists or matches.
func TestPebbleStorage_AdmittedDecisionReadsRefusedAfterDrainTimeoutSeal(t *testing.T) {
	b := newRealSealBarrierDrain(t, -1)
	cfg := pebblestore.DefaultConfig(t.TempDir())
	cfg.FS = pebblestore.WrapVFS(vfs.Default, atrest.New(b).Wrap)
	s, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set k: %v", err)
	}
	if err := s.Set([]byte("p/1"), []byte("1")); err != nil {
		t.Fatalf("Set p/1: %v", err)
	}

	adm, err := pebblestore.AdmitForTest(s)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	view := s.Admitted(adm)

	if err := b.Seal(); err == nil {
		t.Fatal("Seal with an admission live and no drain wait = nil; want a drain timeout")
	}
	if !b.IsSealed() {
		t.Fatal("the barrier is not sealed after a drain timeout")
	}

	ctx := context.Background()
	var refused *pebblestore.SealedError
	for _, tc := range []struct {
		name          string
		key, expected []byte
	}{
		{"missing key", []byte("absent"), []byte("v")},
		{"mismatched value", []byte("k"), []byte("x")},
		{"matching value", []byte("k"), []byte("v")},
	} {
		ok, err := view.CompareAndSwap(ctx, tc.key, tc.expected, []byte("w"))
		if ok || !errors.As(err, &refused) {
			t.Fatalf("admitted CompareAndSwap (%s) on a sealed barrier = %v, %v; want false and a *SealedError", tc.name, ok, err)
		}
	}
	for _, tc := range []struct {
		name  string
		start []byte
	}{
		{"empty range", []byte("zzz")},
		{"populated range", []byte("p/")},
	} {
		if err := view.DeleteRange(tc.start, nil); !errors.As(err, &refused) {
			t.Fatalf("admitted unbounded DeleteRange (%s) on a sealed barrier = %v; want a *SealedError", tc.name, err)
		}
	}
	adm.Done()

	if err := b.Unseal(ctx, seal.MustCredentials(ctx, []byte(barrierSealPassphrase))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	for k, want := range map[string]string{"k": "v", "p/1": "1"} {
		if v, err := s.Get([]byte(k)); err != nil || string(v) != want {
			t.Fatalf("Get %s after unseal = %q, %v; want %q: a refused write reached the database", k, v, err, want)
		}
	}
	if v, err := s.Get([]byte("absent")); err != nil || v != nil {
		t.Fatalf("Get absent after unseal = %q, %v; want nothing: a refused write reached the database", v, err)
	}
}
