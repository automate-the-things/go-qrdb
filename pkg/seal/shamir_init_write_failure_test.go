// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package seal

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// newShamirInitNode returns a 2-of-3 Shamir barrier over base that has holders
// to split its key to.
func newShamirInitNode(t *testing.T, base StorageBackend) *holderFixture {
	t.Helper()
	f := &holderFixture{
		t:        t,
		b:        newShamirNode(t, base, 2, 3),
		dist:     newCaptureDistributor(holderNames(3)...),
		verifier: newTestVerifier(),
	}
	f.b.SetCeremonyDistributor(f.dist)
	f.b.SetHolderVerifier(f.verifier)
	return f
}

// requireInitCompletes initializes f and proves its holders' shares open it.
func requireInitCompletes(t *testing.T, f *holderFixture) {
	t.Helper()
	params, err := f.b.InitializeShamir(context.Background(), "")
	if err != nil {
		t.Fatalf("InitializeShamir after the failed one: %v", err)
	}
	if params.ShareCount != 3 {
		t.Fatalf("distributed %d shares, want 3", params.ShareCount)
	}
	f.sealWith("h1", "h2")
	if o := f.quorum(DomainUnseal, OpUnseal, "h1", "h3"); !o.Complete {
		t.Fatal("the retried initialization's shares do not unseal the barrier")
	}
}

// TestInitializeShamir_WriteFailureCanBeCompleted proves an initialization
// that fails once its root key is in the store leaves nothing behind: the same
// process, and a restarted one, can initialize the barrier and hand out shares.
func TestInitializeShamir_WriteFailureCanBeCompleted(t *testing.T) {
	writes := map[string]failOnceBackend{
		"ambiguous root-key write": {key: "root-key", keep: true},
		"failed metadata write":    {key: "root-key" + metadataPathSuffix},
		"ambiguous metadata write": {key: "root-key" + metadataPathSuffix, keep: true},
	}
	for name, tc := range writes {
		for _, restart := range []bool{false, true} {
			retry := "same process"
			if restart {
				retry = "after a restart"
			}
			t.Run(name+"/"+retry, func(t *testing.T) {
				backend := tc
				backend.StorageBackend = NewMemoryBackend()
				f := newShamirInitNode(t, &backend)
				if _, err := f.b.InitializeShamir(context.Background(), ""); !errors.Is(err, errInitWrite) {
					t.Fatalf("InitializeShamir = %v, want %v", err, errInitWrite)
				}
				assertUninitialized(t, f.b, &backend)
				if restart {
					f = newShamirInitNode(t, &backend)
				}
				requireInitCompletes(t, f)
			})
		}
	}
}

// cancellingBackend cancels the caller's context as it fails the metadata
// write, and refuses every call made on a cancelled context, as a replicated
// store does.
type cancellingBackend struct {
	StorageBackend
	cancel context.CancelFunc
}

func (c *cancellingBackend) Put(ctx context.Context, key string, data []byte) error {
	if key == "root-key"+metadataPathSuffix {
		c.cancel()
		return ctx.Err()
	}
	return c.StorageBackend.Put(ctx, key, data)
}

func (c *cancellingBackend) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.StorageBackend.Delete(ctx, key)
}

func (c *cancellingBackend) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return c.StorageBackend.CompareAndDelete(ctx, key, expected)
}

func TestInitializeShamir_CancelledRequestIsUndone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend := &cancellingBackend{StorageBackend: NewMemoryBackend(), cancel: cancel}
	f := newShamirInitNode(t, backend)
	if _, err := f.b.InitializeShamir(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("InitializeShamir = %v, want %v", err, context.Canceled)
	}
	assertUninitialized(t, f.b, backend)
}

// racingRootKeyStore stores another initializer's root key and metadata just
// before this one's root-key write, which then fails with err or, when err is
// nil, loses the compare-and-set.
type racingRootKeyStore struct {
	StorageBackend
	winner []byte
	err    error
}

func (r *racingRootKeyStore) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if key != "root-key" {
		return r.StorageBackend.PutIfAbsent(ctx, key, data)
	}
	if err := r.Put(ctx, key, r.winner); err != nil {
		return false, err
	}
	if err := r.Put(ctx, key+metadataPathSuffix, []byte("winner metadata")); err != nil {
		return false, err
	}
	if r.err != nil {
		return false, r.err
	}
	return r.StorageBackend.PutIfAbsent(ctx, key, data)
}

// TestInitializeShamir_KeepsAnotherInitializersKey proves the undo never
// deletes what another initializer stored, whether this one learned that it
// lost or only that its write failed.
func TestInitializeShamir_KeepsAnotherInitializersKey(t *testing.T) {
	cases := map[string]struct{ writeErr, want error }{
		"lost compare-and-set":  {nil, ErrAlreadyInitialized},
		"write reported failed": {errInitWrite, errInitWrite},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			// The winner is a real Shamir key, so only its bytes tell it from
			// the loser's.
			other := newHolderFixture(t, 2, 3)
			winner, err := other.b.base.Get(ctx, "root-key")
			if err != nil {
				t.Fatal(err)
			}
			backend := &racingRootKeyStore{StorageBackend: NewMemoryBackend(), winner: winner, err: tc.writeErr}
			f := newShamirInitNode(t, backend)
			if _, err := f.b.InitializeShamir(ctx, ""); !errors.Is(err, tc.want) {
				t.Fatalf("InitializeShamir = %v, want %v", err, tc.want)
			}
			if !f.b.IsSealed() {
				t.Error("the losing barrier is unsealed")
			}
			for key, want := range map[string][]byte{"root-key": winner, "root-key" + metadataPathSuffix: []byte("winner metadata")} {
				got, err := backend.Get(ctx, key)
				if err != nil {
					t.Fatalf("the other initializer's %s: %v", key, err)
				}
				if !bytes.Equal(got, want) {
					t.Errorf("the other initializer's %s was replaced", key)
				}
			}
		})
	}
}

// undeletableRootKeyStore fails the metadata write and every root-key delete.
type undeletableRootKeyStore struct {
	failOnceBackend
	err error
}

func (u *undeletableRootKeyStore) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return false, u.err
}

func TestInitializeShamir_FailedUndoReportsBothFailures(t *testing.T) {
	stuck := errors.New("delete failed")
	backend := &undeletableRootKeyStore{
		failOnceBackend: failOnceBackend{StorageBackend: NewMemoryBackend(), key: "root-key" + metadataPathSuffix},
		err:             stuck,
	}
	f := newShamirInitNode(t, backend)
	_, err := f.b.InitializeShamir(context.Background(), "")
	var rbErr *ShamirInitRollbackError
	if !errors.As(err, &rbErr) || !errors.Is(err, errInitWrite) || !errors.Is(err, stuck) {
		t.Fatalf("InitializeShamir = %v, want *ShamirInitRollbackError carrying both failures", err)
	}
	if !f.b.IsSealed() {
		t.Error("the barrier is unsealed after a failed undo")
	}
}

// TestArmedNode_RootKeyWriteFailureKeepsItArmed proves the holders can key an
// armed node with their next quorum after its root key was stored but reported
// failed.
func TestArmedNode_RootKeyWriteFailureKeepsItArmed(t *testing.T) {
	first := newHolderFixture(t, 2, 3)
	n := newArmedNode(t, first)
	n.b.base = &failOnceBackend{StorageBackend: n.base, key: "root-key", keep: true}

	n.submit("h1", first.dist.share(DomainUnseal, "h1"))
	if _, err := n.submit("h2", first.dist.share(DomainUnseal, "h2")); !errors.Is(err, errInitWrite) {
		t.Fatalf("quorum over a failing store = %v, want %v", err, errInitWrite)
	}
	if n.keyed() || !n.b.ShamirArmed() {
		t.Fatalf("after the failure: keyed=%v armed=%v, want an armed keyless node", n.keyed(), n.b.ShamirArmed())
	}
	n.submit("h1", first.dist.share(DomainUnseal, "h1"))
	if o, err := n.submit("h3", first.dist.share(DomainUnseal, "h3")); err != nil || !o.Complete {
		t.Fatalf("the next quorum = %+v, %v", o, err)
	}
}

// TestArmedNode_WrappedKeyWriteFailureSaysRestart proves a failure after the
// root key is stored rolls it back and names the restart the retry needs.
func TestArmedNode_WrappedKeyWriteFailureSaysRestart(t *testing.T) {
	first := newHolderFixture(t, 2, 3)
	n := newArmedNode(t, first)
	n.b.base = &failOnceBackend{StorageBackend: n.base, key: n.b.wrappedKeyPath(DomainUnseal)}

	n.submit("h1", first.dist.share(DomainUnseal, "h1"))
	_, err := n.submit("h2", first.dist.share(DomainUnseal, "h2"))
	if !errors.Is(err, errInitWrite) || !strings.Contains(err.Error(), "restart the node") {
		t.Fatalf("quorum over a failing store = %v, want the write failure and the restart it needs", err)
	}
	if n.keyed() {
		t.Error("the rolled-back root key is still stored")
	}
	n.submit("h1", first.dist.share(DomainUnseal, "h1"))
	if _, err := n.submit("h3", first.dist.share(DomainUnseal, "h3")); !errors.Is(err, ErrRestartRequired) {
		t.Fatalf("the next quorum = %v, want ErrRestartRequired", err)
	}
}

// TestUnseal_WritesMissingMetadata proves an unseal repairs the metadata a
// failed write left out, so a restarted node reports the barrier initialized,
// at an unchanged time, before anyone unseals it.
func TestUnseal_WritesMissingMetadata(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "same process"
		if restart {
			name = "after a restart"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			backend := &failOnceBackend{StorageBackend: NewMemoryBackend(), key: initRetryRootKey + metadataPathSuffix}
			b := newInitRetryBarrier(t, backend, NewDeferredSoftwareStrategy())
			assertInitWriteFailed(t, b)
			if restart {
				b = newInitRetryBarrier(t, backend, NewDeferredSoftwareStrategy())
			}
			if err := b.Unseal(ctx, initRetryCreds()); err != nil {
				t.Fatal(err)
			}
			want := b.Status().InitializedAt
			if want.IsZero() {
				t.Fatal("the unsealed barrier reports it was never initialized")
			}

			cold := newInitRetryBarrier(t, backend, NewDeferredSoftwareStrategy())
			if got := cold.Status().InitializedAt; !got.Equal(want) {
				t.Errorf("a restarted, sealed barrier reports it initialized at %v, want %v", got, want)
			}
			if err := cold.Unseal(ctx, initRetryCreds()); err != nil {
				t.Fatal(err)
			}
			if got := cold.Status().InitializedAt; !got.Equal(want) {
				t.Errorf("a later unseal changed the initialization time to %v, want %v", got, want)
			}
		})
	}
}

// unreadableMetadataStore fails every metadata read and records writes of it.
type unreadableMetadataStore struct {
	StorageBackend
	broken bool
	writes int
}

func (u *unreadableMetadataStore) Get(ctx context.Context, key string) ([]byte, error) {
	if u.broken && strings.HasSuffix(key, metadataPathSuffix) {
		return nil, errInitWrite
	}
	return u.StorageBackend.Get(ctx, key)
}

func (u *unreadableMetadataStore) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if u.broken && strings.HasSuffix(key, metadataPathSuffix) {
		u.writes++
	}
	return u.StorageBackend.PutIfAbsent(ctx, key, data)
}

// TestUnseal_UnreadableMetadataIsNotReplaced proves only absent metadata is
// written: metadata that cannot be read may hold the real time.
func TestUnseal_UnreadableMetadataIsNotReplaced(t *testing.T) {
	ctx := context.Background()
	backend := &unreadableMetadataStore{StorageBackend: NewMemoryBackend()}
	b := newInitRetryBarrier(t, backend, NewDeferredSoftwareStrategy())
	if err := b.Initialize(ctx, initRetryCreds()); err != nil {
		t.Fatal(err)
	}
	backend.broken = true
	before := time.Now().UTC()
	cold := newInitRetryBarrier(t, backend, NewDeferredSoftwareStrategy())
	if err := cold.Unseal(ctx, initRetryCreds()); err != nil {
		t.Fatal(err)
	}
	if got := cold.Status().InitializedAt; got.Before(before) {
		t.Errorf("InitializedAt = %v, want the time of the unseal", got)
	}
	if backend.writes != 0 {
		t.Errorf("the unseal wrote unreadable metadata %d times", backend.writes)
	}
}

// TestUnseal_FailedMetadataRepairStillUnseals proves the repair is best
// effort: the unseal stands, and the next one repairs the metadata.
func TestUnseal_FailedMetadataRepairStillUnseals(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBackend()
	metaPath := initRetryRootKey + metadataPathSuffix
	b := newInitRetryBarrier(t, &failOnceBackend{StorageBackend: store, key: metaPath}, NewDeferredSoftwareStrategy())
	assertInitWriteFailed(t, b)

	b = newInitRetryBarrier(t, &failOnceBackend{StorageBackend: store, key: metaPath}, NewDeferredSoftwareStrategy())
	if err := b.Unseal(ctx, initRetryCreds()); err != nil {
		t.Fatalf("Unseal with a failing metadata repair: %v", err)
	}
	want := b.Status().InitializedAt
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := b.Unseal(ctx, initRetryCreds()); err != nil {
		t.Fatal(err)
	}
	if got := newInitRetryBarrier(t, store, NewDeferredSoftwareStrategy()).Status().InitializedAt; want.IsZero() || !got.Equal(want) {
		t.Errorf("persisted initialization time = %v, want %v", got, want)
	}
}
