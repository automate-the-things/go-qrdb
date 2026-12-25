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
	"testing"
)

const initRetryRootKey = "test/root-key"

var errInitWrite = errors.New("injected write failure")

// failOnceBackend fails the first write of one key. With keep set the write
// reaches the store before the error is reported: an ambiguous write.
type failOnceBackend struct {
	StorageBackend
	key    string
	keep   bool
	failed bool
}

func (f *failOnceBackend) fails(key string) bool {
	if f.failed || key != f.key {
		return false
	}
	f.failed = true
	return true
}

func (f *failOnceBackend) Put(ctx context.Context, key string, data []byte) error {
	if !f.fails(key) {
		return f.StorageBackend.Put(ctx, key, data)
	}
	if f.keep {
		if err := f.StorageBackend.Put(ctx, key, data); err != nil {
			return err
		}
	}
	return errInitWrite
}

func (f *failOnceBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if !f.fails(key) {
		return f.StorageBackend.PutIfAbsent(ctx, key, data)
	}
	if f.keep {
		if _, err := f.StorageBackend.PutIfAbsent(ctx, key, data); err != nil {
			return false, err
		}
	}
	return false, errInitWrite
}

func initRetryCreds() Credentials {
	return MustCredentials(context.Background(), []byte("the-init-secret"))
}

func newInitRetryBarrier(t *testing.T, backend StorageBackend, strategy SealingStrategy) *StorageBarrier {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), backend, BarrierConfig{RootKeyPath: initRetryRootKey}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// assertInitWriteFailed initializes b, requires the injected failure, and
// requires that it left b sealed without telling any unseal observer.
func assertInitWriteFailed(t *testing.T, b *StorageBarrier) {
	t.Helper()
	unsealed := 0
	b.OnUnsealed(func(context.Context) { unsealed++ })
	if err := b.Initialize(context.Background(), initRetryCreds()); !errors.Is(err, errInitWrite) {
		t.Fatalf("Initialize = %v, want %v", err, errInitWrite)
	}
	if !b.IsSealed() {
		t.Error("a failed Initialize left the barrier unsealed")
	}
	if !b.barrier.IsSealed() {
		t.Error("a failed Initialize left the root key in the epoch barrier")
	}
	if unsealed != 0 {
		t.Errorf("a failed Initialize ran the unseal observers %d times", unsealed)
	}
}

// assertUsableAcrossRestart writes through b and reads the value back through
// a second barrier over the same store, unsealed with the init secret.
func assertUsableAcrossRestart(t *testing.T, b *StorageBarrier, backend StorageBackend, strategy SealingStrategy) {
	t.Helper()
	ctx := context.Background()
	want := []byte("value")
	if err := b.Put(ctx, "k", want); err != nil {
		t.Fatalf("Put after the retry: %v", err)
	}
	restarted := newInitRetryBarrier(t, backend, strategy)
	if err := restarted.Unseal(ctx, initRetryCreds()); err != nil {
		t.Fatalf("Unseal after a restart: %v", err)
	}
	got, err := restarted.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get after a restart: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("Get after a restart = %q, want %q", got, want)
	}
}

// TestInitialize_RootKeyWriteFails_RetrySucceeds proves a failed root-key
// write leaves nothing behind: the same barrier initializes on the next call.
func TestInitialize_RootKeyWriteFails_RetrySucceeds(t *testing.T) {
	parallelUnderFIPS(t)
	strategies := map[string]func() SealingStrategy{
		"software": func() SealingStrategy { return NewDeferredSoftwareStrategy() },
		"none":     func() SealingStrategy { return NewNoneStrategy() },
	}
	for name, strategy := range strategies {
		t.Run(name, func(t *testing.T) {
			backend := &failOnceBackend{StorageBackend: NewMemoryBackend(), key: initRetryRootKey}
			b := newInitRetryBarrier(t, backend, strategy())
			assertInitWriteFailed(t, b)

			if err := b.Initialize(context.Background(), initRetryCreds()); err != nil {
				t.Fatalf("Initialize after a failed root-key write: %v", err)
			}
			if b.IsSealed() {
				t.Fatal("the retried Initialize left the barrier sealed")
			}
			assertUsableAcrossRestart(t, b, backend, strategy())
		})
	}
}

// TestInitialize_StoredRootKeyThenError_UnsealConverges covers the failures
// that leave the root key in the store: the retry is refused as already
// initialized, and only the secret of the failed call opens the barrier.
func TestInitialize_StoredRootKeyThenError_UnsealConverges(t *testing.T) {
	parallelUnderFIPS(t)
	cases := map[string]failOnceBackend{
		"ambiguous root-key write": {key: initRetryRootKey, keep: true},
		"failed metadata write":    {key: initRetryRootKey + metadataPathSuffix},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tc.StorageBackend = NewMemoryBackend()
			b := newInitRetryBarrier(t, &tc, NewDeferredSoftwareStrategy())
			assertInitWriteFailed(t, b)

			if err := b.Initialize(ctx, initRetryCreds()); !errors.Is(err, ErrAlreadyInitialized) {
				t.Fatalf("Initialize over a stored root key = %v, want ErrAlreadyInitialized", err)
			}
			if err := b.Unseal(ctx, MustCredentials(ctx, []byte("another-secret"))); err == nil {
				t.Fatal("Unseal accepted a secret the root key was not sealed with")
			}
			if err := b.Unseal(ctx, initRetryCreds()); err != nil {
				t.Fatalf("Unseal with the init secret: %v", err)
			}
			if b.Status().InitializedAt.IsZero() {
				t.Error("the barrier reports it was never initialized")
			}
			assertUsableAcrossRestart(t, b, &tc, NewDeferredSoftwareStrategy())
		})
	}
}
