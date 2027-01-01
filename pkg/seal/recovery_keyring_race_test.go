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

package seal

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// steppedBackend runs one step of a test just before the first read or the
// first delete of the key that step names.
type steppedBackend struct {
	*MemoryBackend
	getKey, deleteKey string
	once              *sync.Once
	step              func()
}

func (s steppedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.getKey {
		s.once.Do(s.step)
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s steppedBackend) Delete(ctx context.Context, key string) error {
	if key == s.deleteKey {
		s.once.Do(s.step)
	}
	return s.MemoryBackend.Delete(ctx, key)
}

// waitSignal is a context that reports the first time a caller waits on it.
type waitSignal struct {
	context.Context
	once    *sync.Once
	waiting chan struct{}
}

func newWaitSignal() waitSignal {
	return waitSignal{Context: context.Background(), once: &sync.Once{}, waiting: make(chan struct{})}
}

func (w waitSignal) Done() <-chan struct{} {
	w.once.Do(func() { close(w.waiting) })
	return w.Context.Done()
}

func memoryBase(t *testing.T, b *StorageBarrier) *MemoryBackend {
	t.Helper()
	mem, ok := b.base.(*MemoryBackend)
	if !ok {
		t.Fatal("test precondition: the fixture uses the memory backend")
	}
	return mem
}

// An initialization that starts after a replacement checked that the barrier
// is sealed waits for the replacement and is then refused. Run in between, it
// would open the barrier with its own key and the replacement would overwrite
// that key's only record.
func TestRecoveryKeyring_InitializeWaitsForAReplacement(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	record, _, _, err := parseRecoveryKeyring(blob)
	if err != nil {
		t.Fatal(err)
	}
	dst := newKeyringDestination(t)
	mem := memoryBase(t, dst)

	initialized, waiting := make(chan error, 1), make(chan struct{})
	dst.rootKeyUnsealWaiting = func() { close(waiting) }
	dst.base = steppedBackend{MemoryBackend: mem, getKey: dst.config.RootKeyPath, once: &sync.Once{}, step: func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			initialized <- dst.Initialize(ctx, MustCredentials(ctx, []byte("node-password")))
		}()
		select {
		case <-waiting:
		case <-done:
		}
	}}
	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ReplaceRecoveryKeyring: %v", err)
	}
	if err := <-initialized; !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("Initialize during a replacement = %v, want ErrAlreadyInitialized", err)
	}
	if !dst.IsSealed() || !dst.barrier.IsSealed() {
		t.Fatal("the barrier is open over the keyring's record with another root key")
	}
	if got := keyRecords(t, dst)[dst.config.RootKeyPath]; got != string(record) {
		t.Fatalf("stored root-key record = %s, want the keyring's", got)
	}
}

// A replacement that starts during a recovery-key deletion waits for it: the
// deletion removes the old wrap, never the one the replacement installs.
func TestRecoveryKeyring_ReplaceWaitsForADeletion(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	_, recovery, _, err := parseRecoveryKeyring(blob)
	if err != nil {
		t.Fatal(err)
	}
	dst := keyringSourceWithKeys(t)
	path := dst.wrappedKeyPath(DomainRecovery)
	replaced := make(chan error, 1)
	dst.base = steppedBackend{MemoryBackend: memoryBase(t, dst), deleteKey: path, once: &sync.Once{}, step: func() {
		if err := dst.Seal(); err != nil {
			t.Error(err)
		}
		ctx, done := newWaitSignal(), make(chan struct{})
		go func() {
			defer close(done)
			replaced <- dst.ReplaceRecoveryKeyring(ctx, blob)
		}()
		select {
		case <-ctx.waiting:
		case <-done:
		}
	}}
	if err := dst.DeleteRecoveryKeys(context.Background()); err != nil {
		t.Fatalf("DeleteRecoveryKeys: %v", err)
	}
	if err := <-replaced; err != nil {
		t.Fatalf("ReplaceRecoveryKeyring: %v", err)
	}
	if got := keyRecords(t, dst)[path]; got != string(recovery) {
		t.Fatalf("stored recovery wrap = %q, want the keyring's", got)
	}
}

// A deletion that waited for the recovery domain checks the seal afterwards:
// when the barrier was sealed meanwhile it deletes nothing. One whose context
// ends while it waits deletes nothing either.
func TestDeleteRecoveryKeys_ChecksTheSealUnderTheRecoverySlot(t *testing.T) {
	b := keyringSourceWithKeys(t)
	before := keyRecords(t, b)
	release, err := b.lockRedistribution(context.Background(), DomainRecovery)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.DeleteRecoveryKeys(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("deletion with an ended context = %v, want context.Canceled", err)
	}
	assertKeyRecords(t, "canceled", b, before)

	ctx, deleted := newWaitSignal(), make(chan error, 1)
	go func() { deleted <- b.DeleteRecoveryKeys(ctx) }()
	select {
	case <-ctx.waiting:
	case err := <-deleted:
		t.Fatalf("DeleteRecoveryKeys returned %v without waiting for the recovery domain", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	release()
	if err := <-deleted; !errors.Is(err, ErrSealed) {
		t.Fatalf("deletion on a barrier sealed meanwhile = %v, want ErrSealed", err)
	}
	assertKeyRecords(t, "sealed", b, before)
}

// openRecoveryRound plants an open recovery round in b.
func openRecoveryRound(b *StorageBarrier) {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	if b.rounds == nil {
		b.rounds = newQuorumRounds()
	}
	b.rounds[quorumRoundKey{domain: DomainRecovery, op: OpRecover}] = &quorumRound{domain: DomainRecovery, op: OpRecover}
}

func openRounds(b *StorageBarrier) int {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	return len(b.rounds)
}

// A batch proven not applied leaves what the barrier remembers of the record
// it keeps: the running recovery round, the strategy and the initialization
// time.
func TestRecoveryKeyring_ReplaceProvenNotAppliedKeepsTheRound(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	dst := staleSealedBarrier(t)
	before, initAt := keyRecords(t, dst), dst.Status().InitializedAt
	dst.activeStrategy.Store(StrategyShamir)
	openRecoveryRound(dst)
	base := dst.base
	dst.base = keyringFaultBackend{StorageBackend: base, batchErr: &kvstore.NotAppliedError{Err: errKeyringBatch}}
	if err := dst.ReplaceRecoveryKeyring(context.Background(), blob); !errors.Is(err, kvstore.ErrNotApplied) || !errors.Is(err, errKeyringBatch) {
		t.Fatalf("replace = %v, want the backend's not-applied error", err)
	}
	dst.base = base
	assertKeyRecords(t, "not applied", dst, before)
	if n := openRounds(dst); n != 1 {
		t.Fatalf("%d open rounds after a batch that wrote nothing, want 1", n)
	}
	if got := dst.strategyOrPersisted(); got != StrategyShamir {
		t.Fatalf("a batch that wrote nothing made the barrier forget its strategy: %q", got)
	}
	if got, ok := dst.initializedAt.Load().(time.Time); !ok || !got.Equal(initAt) {
		t.Fatalf("remembered initialization time = %v, want %v", got, initAt)
	}
}

// lostAnswerBackend applies the guarded batch and then reports an error.
type lostAnswerBackend struct{ *MemoryBackend }

func (l lostAnswerBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if _, err := l.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes); err != nil {
		return false, err
	}
	return false, errKeyringBatch
}

// After an error that may have committed, the initialization status is read
// from storage again, both on a barrier that remembered the old record's time
// and on one that remembered it was never initialized.
func TestRecoveryKeyring_ReplaceUnclearOutcomeForgetsTheInitializationStatus(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	for name, dst := range map[string]*StorageBarrier{
		"stale record": staleSealedBarrier(t),
		"empty":        newKeyringDestination(t),
	} {
		old := dst.Status().InitializedAt
		if _, known := dst.InitializedCached(); !known {
			t.Fatalf("%s: test precondition: the barrier remembers its initialization status", name)
		}
		openRecoveryRound(dst)
		dst.base = lostAnswerBackend{memoryBase(t, dst)}
		if err := dst.ReplaceRecoveryKeyring(ctx, blob); !errors.Is(err, errKeyringBatch) {
			t.Fatalf("%s: replace = %v, want the backend's error", name, err)
		}
		if initialized, known := dst.InitializedCached(); known {
			t.Fatalf("%s: initialization status after an unclear outcome is remembered as %v", name, initialized)
		}
		if n := openRounds(dst); n != 0 {
			t.Fatalf("%s: %d rounds with shares of the old key are still open", name, n)
		}
		stored, err := dst.loadInitializedAt(ctx)
		if err != nil || stored.IsZero() || stored.Equal(old) {
			t.Fatalf("%s: test precondition: stored initialization time = %v, %v; want a new one", name, stored, err)
		}
		if got := dst.Status().InitializedAt; !got.Equal(stored) {
			t.Fatalf("%s: status initialization time = %v, want the stored %v", name, got, stored)
		}
	}
}
