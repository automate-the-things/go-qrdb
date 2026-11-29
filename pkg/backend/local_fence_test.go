package backend

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// TestLocalBackend_FenceHoldsWrites: a write issued while the fence is held
// waits for it -- queued, not applied and not refused -- and applies once
// the fence is released.
func TestLocalBackend_FenceHoldsWrites(t *testing.T) {
	lb := newTestLocalBackend()
	cmd, err := kv.EncodePut([]byte("k1"), []byte("v1"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}

	release, err := lb.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, perr := lb.SyncPropose(context.Background(), 1, cmd)
		done <- perr
	}()
	for queued := 0; queued == 0; {
		lb.queueMu.Lock()
		queued = len(lb.queue)
		lb.queueMu.Unlock()
		runtime.Gosched()
	}
	select {
	case perr := <-done:
		t.Fatalf("SyncPropose returned under the fence: %v; want it to wait", perr)
	default:
	}

	release()
	release() // idempotent
	if perr := <-done; perr != nil {
		t.Fatalf("SyncPropose after release: %v", perr)
	}
}

// TestLocalBackend_FenceHonoursContext: a fence waiting on a held token
// ends with its context.
func TestLocalBackend_FenceHonoursContext(t *testing.T) {
	lb := newTestLocalBackend()
	release, err := lb.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := lb.Fence(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("second Fence = %v; want context.Canceled", err)
	}
}
