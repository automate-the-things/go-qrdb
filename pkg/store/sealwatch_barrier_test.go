package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

const storeSealPassphrase = "store-admitted-reader-passphrase"

func newStoreSealBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(storeSealPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	cfg := seal.BarrierConfig{RootKeyPath: "store-admitted-root-key", SealDrainTimeout: time.Minute}
	b, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(), cfg, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte(storeSealPassphrase))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// On the raft path, a seal through the real barrier over the encrypted
// filesystem that closes its gate in the middle of a snapshot recovery
// refuses the store's public reads at once, while the recovery, admitted
// before the close, finishes its own reads and writes; the seal completes
// only after the recovery returns.
func TestMVCCRecover_RealSealRefusesPublicReadsWhileRecoveryCompletes(t *testing.T) {
	ctx := context.Background()
	b := newStoreSealBarrier(t)
	s := NewMVCCStateMachine(&pebble.Options{FS: pebbleStorage.WrapVFS(vfs.NewMem(), atrest.New(b).Wrap)})
	if _, err := s.Open(ctx, "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })
	cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(ctx, []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var snap bytes.Buffer
	if err := s.SaveSnapshot(ctx, snapCtx, &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	sealed := make(chan error, 1)
	hooked := false
	recoverClearedHook = func() {
		hooked = true
		go func() { sealed <- b.Seal() }()
		for !b.Quiesce().Closed() {
			runtime.Gosched()
		}
		var refused *pebbleStorage.SealedError
		if err := s.seals.Readable(); !errors.As(err, &refused) {
			t.Errorf("public read check while the recovery drains = %v; want a *SealedError", err)
		}
		select {
		case err := <-sealed:
			t.Errorf("Seal returned %v with the recovery in flight", err)
		default:
		}
	}
	t.Cleanup(func() { recoverClearedHook = nil })

	if err := s.RecoverFromSnapshot(ctx, &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot across the seal: %v", err)
	}
	if !hooked {
		t.Fatal("the recovery did not reach its hook")
	}
	if err := <-sealed; err != nil {
		t.Fatalf("Seal = %v", err)
	}
	var refused *pebbleStorage.SealedError
	if err := s.seals.Readable(); !errors.As(err, &refused) {
		t.Fatalf("public read check after the seal = %v; want a *SealedError", err)
	}
}
