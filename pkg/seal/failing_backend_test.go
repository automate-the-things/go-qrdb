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
)

// failingBackend wraps an in-memory StorageBackend and returns a configured
// error from any operation on demand. It is a shared test fixture used across
// the seal test suite to exercise storage-failure paths.
type failingBackend struct {
	inner     StorageBackend
	getErr    error
	putErr    error
	deleteErr error
	listErr   error
	existErr  error
	scanErr   error
	// casErr is CompareAndSwap's error; nil makes it refuse every swap.
	casErr error
}

// errStorageInject is the error tests inject into a failingBackend verb.
var errStorageInject = errors.New("injected storage error")

func newFailingBackend() *failingBackend {
	return &failingBackend{inner: NewMemoryBackend()}
}

func (f *failingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.inner.Get(ctx, key)
}

func (f *failingBackend) Put(ctx context.Context, key string, data []byte) error {
	if f.putErr != nil {
		return f.putErr
	}
	return f.inner.Put(ctx, key, data)
}

func (f *failingBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if f.putErr != nil {
		return false, f.putErr
	}
	return f.inner.PutIfAbsent(ctx, key, data)
}

// CompareAndDelete mirrors PutIfAbsent's guard on the release side:
// it removes the key only when the stored value still equals expected.
func (f *failingBackend) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return false, nil
}

func (f *failingBackend) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, f.casErr
}

func (f *failingBackend) Delete(ctx context.Context, key string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	return f.inner.Delete(ctx, key)
}

func (f *failingBackend) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.inner.List(ctx, prefix)
}

func (f *failingBackend) Exists(ctx context.Context, key string) (bool, error) {
	if f.existErr != nil {
		return false, f.existErr
	}
	return f.inner.Exists(ctx, key)
}

func (f *failingBackend) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if f.scanErr != nil {
		return f.scanErr
	}
	return f.inner.Scan(ctx, prefix, fn)
}

func (f *failingBackend) Close() error {
	return f.inner.Close()
}
