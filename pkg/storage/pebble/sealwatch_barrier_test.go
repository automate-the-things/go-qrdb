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
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(barrierSealPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	cfg := seal.BarrierConfig{RootKeyPath: "pebble-admitted-root-key", SealDrainTimeout: time.Minute}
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

	adm, err := s.AdmitForTest()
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
