package backend

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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

func TestLocalBackend_FenceFailsWhenClosed(t *testing.T) {
	lb := newTestLocalBackend()
	if err := lb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var closed *BackendClosedError
	if _, err := lb.Fence(context.Background()); !errors.As(err, &closed) {
		t.Fatalf("Fence on a closed backend = %v; want BackendClosedError", err)
	}
}

// reloadingSM is a state machine that keeps the counters, indexes and
// leases an online restore asks the backend to reload.
type reloadingSM struct {
	*SimpleStateMachine
	reloaded []string
	err      error
}

func (r *reloadingSM) ReloadRevision() error {
	r.reloaded = append(r.reloaded, "revision")
	return r.err
}

func (r *reloadingSM) ReloadIndexes() error {
	r.reloaded = append(r.reloaded, "indexes")
	return r.err
}

func (r *reloadingSM) ReloadLeases() error {
	r.reloaded = append(r.reloaded, "leases")
	return r.err
}

func TestLocalBackend_ReloadsReachTheStateMachine(t *testing.T) {
	plain := newTestLocalBackend()
	for name, reload := range map[string]func() error{
		"revision": plain.ReloadRevision, "indexes": plain.ReloadIndexes, "leases": plain.ReloadLeases,
	} {
		if err := reload(); err != nil {
			t.Fatalf("Reload %s on a state machine without it = %v", name, err)
		}
	}

	sm := &reloadingSM{SimpleStateMachine: NewSimpleStateMachine(memory.NewStorage(), nil)}
	lb := NewLocalBackend(sm)
	if err := lb.ReloadRevision(); err != nil {
		t.Fatal(err)
	}
	if err := lb.ReloadIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := lb.ReloadLeases(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sm.reloaded, ","); got != "revision,indexes,leases" {
		t.Fatalf("reloaded %q", got)
	}
	sm.err = errors.New("reload failed")
	for _, reload := range []func() error{lb.ReloadRevision, lb.ReloadIndexes, lb.ReloadLeases} {
		if err := reload(); !errors.Is(err, sm.err) {
			t.Fatalf("reload = %v; want the state machine's error", err)
		}
	}
}

func TestLocalBackend_ObserverAndFollowerRead(t *testing.T) {
	lb := newTestLocalBackend()
	var opErr *ClusterOperationError
	if _, err := lb.RequestAddObserverWithIdentity(context.Background(), 1, 2, "addr", "id", 0); !errors.As(err, &opErr) {
		t.Fatalf("RequestAddObserverWithIdentity = %v; want ClusterOperationError", err)
	}
	want, wantErr := lb.SyncRead(context.Background(), 1, []byte("k"))
	got, err := lb.FollowerRead(context.Background(), 1, []byte("k"))
	if (err == nil) != (wantErr == nil) || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("FollowerRead = %v, %v; SyncRead = %v, %v", got, err, want, wantErr)
	}
}
