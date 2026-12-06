package server

import (
	"context"
	"errors"
	"sync"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ErrTenantBackupInProgress is returned, retryable, by a tenant write (a
// standalone home-store operation or a proposal on a tenant's own Raft host)
// while a backup or restore holds the node's tenant write fence.
var ErrTenantBackupInProgress = errors.New("server: tenant backup or restore in progress")

// tenantWriteFence holds back every tenant write of a TenantHostRegistry
// while a backup captures, or a restore replaces, the node's units: a held
// fence refuses each new write with ErrTenantBackupInProgress, and taking it
// waits until every write admitted before it has finished. Writes are
// refused, not held, so a write that nests another (a home operation that
// proposes) cannot deadlock against the drain.
type tenantWriteFence struct {
	mu       sync.Mutex
	held     bool
	inflight int
	// idle is closed when inflight next reaches zero; a drain creates it.
	idle chan struct{}
	// released is closed when the held fence is released; a second fence
	// waits on it.
	released chan struct{}
}

// admit admits one tenant write; ok is false while the fence is held. A nil
// fence admits every write.
func (f *tenantWriteFence) admit() (release func(), ok bool) {
	if f == nil {
		return func() {}, true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.held {
		return nil, false
	}
	f.inflight++
	var once sync.Once
	return func() { once.Do(f.done) }, true
}

func (f *tenantWriteFence) done() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inflight--
	if f.inflight == 0 && f.idle != nil {
		close(f.idle)
		f.idle = nil
	}
}

// hold takes the fence: from its return until release no tenant write is
// admitted and none is in flight. It waits for another holder to release
// and for the admitted writes to finish, honouring ctx; on ctx's end it
// leaves the fence as it found it.
func (f *tenantWriteFence) hold(ctx context.Context) (func(), error) {
	f.mu.Lock()
	for f.held {
		released := f.released
		f.mu.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		f.mu.Lock()
	}
	f.held = true
	released := make(chan struct{})
	f.released = released
	var once sync.Once
	release := func() {
		once.Do(func() {
			f.mu.Lock()
			f.held = false
			f.released = nil
			f.mu.Unlock()
			close(released)
		})
	}
	if f.inflight == 0 {
		f.mu.Unlock()
		return release, nil
	}
	if f.idle == nil {
		f.idle = make(chan struct{})
	}
	idle := f.idle
	f.mu.Unlock()
	select {
	case <-idle:
		return release, nil
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
}

// FenceWrites holds every tenant write of the registry -- each tenant's
// standalone home-store operations (AdmitHome) and the proposals on each
// tenant's own Raft host -- until the returned release is called, so a
// backup reads one consistent cut of every tenant unit. New writes are
// refused with ErrTenantBackupInProgress (retryable) while it is held; it
// returns once the writes admitted before it have finished. A nil registry
// fences nothing.
func (r *TenantHostRegistry) FenceWrites(ctx context.Context) (func(), error) {
	if r == nil {
		return func() {}, nil
	}
	return r.writes.hold(ctx)
}

// fencedHost is the tenant Host's adapter as its data-plane services see it:
// each proposal is admitted against the registry's tenant write fence. The
// snapshot export and import of a backup unit use the bare adapter.
type fencedHost struct {
	*raftbackend.HostAdapter
	tenantID string
	fence    *tenantWriteFence
}

func (h fencedHost) admit() (func(), error) {
	release, ok := h.fence.admit()
	if !ok {
		return nil, &TenantHostError{TenantID: h.tenantID, Op: "propose", Err: ErrTenantBackupInProgress}
	}
	return release, nil
}

// SyncPropose proposes cmd once the tenant write fence admits it.
func (h fencedHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	release, err := h.admit()
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return h.HostAdapter.SyncPropose(ctx, shardID, cmd)
}

// ProposeWithMode proposes cmd under mode once the tenant write fence
// admits it.
func (h fencedHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	release, err := h.admit()
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return h.HostAdapter.ProposeWithMode(ctx, shardID, cmd, mode)
}
