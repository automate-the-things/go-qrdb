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

package credentials

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// testLogger returns a silent logger for testing.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// retrieveBytes retrieves the current value through the Buffer API and copies it
// out for assertions, so tests exercise the supported path rather than the
// deprecated []byte method.
func (s *CredentialService) retrieveBytes(ctx context.Context, name string) ([]byte, error) {
	buf, err := s.RetrieveCredentialBuffer(ctx, name)
	if err != nil {
		return nil, err
	}
	defer buf.Destroy()
	return secure.CopyOut(buf)
}

// retrieveVersionBytes is retrieveBytes for a specific version.
func (s *CredentialService) retrieveVersionBytes(ctx context.Context, name string, version uint64) ([]byte, error) {
	buf, err := s.RetrieveCredentialVersionBuffer(ctx, name, version)
	if err != nil {
		return nil, err
	}
	defer buf.Destroy()
	return secure.CopyOut(buf)
}

// newTestBarrier creates an initialized and unsealed StorageBarrier
// backed by an in-memory storage backend for testing.
func newTestBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()

	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-password"))
	require.NoError(t, err, "NewSoftwareStrategy")

	cfg := seal.BarrierConfig{
		RootKeyPath: "test/root-key",
	}
	b, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), cfg, strategy)
	require.NoError(t, err, "NewStorageBarrier")

	ctx := context.Background()
	err = b.Initialize(ctx, seal.MustCredentials(context.Background(), []byte("test-password-123")))
	require.NoError(t, err, "barrier Initialize")

	return b
}

// --- Constructor tests ---

func TestNewCredentialService_NilConfig_DefaultsToManual(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	assert.Equal(t, StrategyManual, svc.Strategy())
}

func TestNewCredentialService_EmptyConfig_DefaultsToManual(t *testing.T) {
	svc, err := NewCredentialService(&Config{}, nil, testLogger())
	require.NoError(t, err)
	assert.Equal(t, StrategyManual, svc.Strategy())
}

func TestNewCredentialService_BarrierStrategy_Success(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)
	assert.Equal(t, StrategyBarrier, svc.Strategy())
}

func TestNewCredentialService_BarrierStrategy_NilStoreIsUnbound(t *testing.T) {
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, nil, testLogger())
	require.NoError(t, err)
	assert.ErrorIs(t, svc.StoreCredential(context.Background(), "k", []byte("v")), ErrStoreUnavailable)
}

func TestNewCredentialService_InvalidStrategy(t *testing.T) {
	_, err := NewCredentialService(&Config{Strategy: "bogus"}, nil, testLogger())
	assert.ErrorIs(t, err, ErrInvalidStrategy)
}

func TestNewCredentialService_NilLogger(t *testing.T) {
	_, err := NewCredentialService(nil, nil, nil)
	assert.ErrorIs(t, err, ErrNilLogger)
}

// --- StoreCredential tests (manual) ---

func TestStoreCredential_Manual_Success(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	err = svc.StoreCredential(ctx, "api-key", []byte("secret-value"))
	require.NoError(t, err)

	got, err := svc.retrieveBytes(ctx, "api-key")
	require.NoError(t, err)
	assert.Equal(t, []byte("secret-value"), got)
}

func TestStoreCredential_Manual_EmptyName(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.StoreCredential(context.Background(), "", []byte("value"))
	assert.ErrorIs(t, err, ErrEmptyCredentialName)
}

func TestStoreCredential_Manual_WhitespaceName(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.StoreCredential(context.Background(), "   ", []byte("value"))
	assert.ErrorIs(t, err, ErrEmptyCredentialName)
}

func TestStoreCredential_Manual_EmptyValue(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.StoreCredential(context.Background(), "key", []byte{})
	assert.ErrorIs(t, err, ErrEmptyCredentialValue)
}

func TestStoreCredential_Manual_NilValue(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.StoreCredential(context.Background(), "key", nil)
	assert.ErrorIs(t, err, ErrEmptyCredentialValue)
}

func TestStoreCredential_Manual_Overwrite(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("v1")))
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("v2")))

	got, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), got)
}

func TestStoreCredential_Manual_ValueIsolation(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	original := []byte("original-value")
	require.NoError(t, svc.StoreCredential(ctx, "key", original))

	// Mutate the original slice after storing.
	original[0] = 'X'

	got, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, []byte("original-value"), got, "stored value should be isolated from caller mutations")
}

// --- StoreCredential tests (barrier) ---

func TestStoreCredential_Barrier_Success(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	err = svc.StoreCredential(ctx, "db-password", []byte("s3cret"))
	require.NoError(t, err)

	got, err := svc.retrieveBytes(ctx, "db-password")
	require.NoError(t, err)
	assert.Equal(t, []byte("s3cret"), got)
}

// --- RetrieveCredential tests (manual) ---

func TestRetrieveCredential_Manual_AlreadyStored(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("val")))

	got, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, []byte("val"), got)
}

func TestRetrieveCredential_Manual_EmptyName(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	_, err = svc.retrieveBytes(context.Background(), "")
	assert.ErrorIs(t, err, ErrEmptyCredentialName)
}

func TestRetrieveCredential_Manual_ReturnsIsolatedCopy(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("value")))

	got1, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)

	// Mutate the returned slice.
	got1[0] = 'X'

	got2, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, []byte("value"), got2, "subsequent retrieval must return unmodified copy")
}

// --- RetrieveCredential tests (barrier) ---

func TestRetrieveCredential_Barrier_Success(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "token", []byte("abc123")))

	got, err := svc.retrieveBytes(ctx, "token")
	require.NoError(t, err)
	assert.Equal(t, []byte("abc123"), got)
}

func TestRetrieveCredential_Barrier_NotFound(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)

	_, err = svc.retrieveBytes(context.Background(), "nonexistent")
	assert.ErrorIs(t, err, ErrCredentialNotFound)
}

// --- SubmitCredential tests (manual) ---

func TestSubmitCredential_Manual_Success(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	err = svc.SubmitCredential(ctx, "key", []byte("value"))
	require.NoError(t, err)

	got, err := svc.retrieveBytes(ctx, "key")
	require.NoError(t, err)
	assert.Equal(t, []byte("value"), got)
}

func TestSubmitCredential_Manual_UnblocksWaiter(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	registered := make(chan struct{})
	svc.testHooks.afterWaiterRegistered = func() { close(registered) }

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan []byte, 1)
	errs := make(chan error, 1)

	go func() {
		val, err := svc.retrieveBytes(ctx, "pending")
		errs <- err
		results <- val
	}()

	<-registered
	require.NoError(t, svc.SubmitCredential(ctx, "pending", []byte("submitted")))

	assert.NoError(t, <-errs)
	assert.Equal(t, []byte("submitted"), <-results)
}

// TestRetrieveManual_SubmitBeforeWaiterRegisters is the regression test for
// main run 74528: a submit landing between retrieveManual's existence check
// and its waiter registration notified no one, and the late waiter blocked
// forever. The hook runs the submit in exactly that gap.
func TestRetrieveManual_SubmitBeforeWaiterRegisters(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	svc.testHooks.afterManualMiss = func() {
		require.NoError(t, svc.SubmitCredential(ctx, "gap", []byte("submitted")))
	}

	val, err := svc.retrieveBytes(ctx, "gap")
	require.NoError(t, err)
	assert.Equal(t, []byte("submitted"), val)

	svc.waitersMu.Lock()
	defer svc.waitersMu.Unlock()
	assert.Empty(t, svc.waiters, "the waiter must be deregistered")
}

// TestRetrieveManual_SubmitAfterWaiterRegisters covers a submit that both
// stores and delivers between the waiter registration and the re-check: the
// re-check returns the stored value and the delivered copy is dropped.
func TestRetrieveManual_SubmitAfterWaiterRegisters(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	svc.testHooks.afterWaiterRegistered = func() {
		require.NoError(t, svc.SubmitCredential(ctx, "late", []byte("submitted")))
	}

	val, err := svc.retrieveBytes(ctx, "late")
	require.NoError(t, err)
	assert.Equal(t, []byte("submitted"), val)

	svc.waitersMu.Lock()
	defer svc.waitersMu.Unlock()
	assert.Empty(t, svc.waiters, "the waiter must be deregistered")
}

func TestSubmitCredential_Manual_AlreadySubmitted(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.SubmitCredential(ctx, "key", []byte("v1")))

	err = svc.SubmitCredential(ctx, "key", []byte("v2"))
	assert.ErrorIs(t, err, ErrCredentialAlreadySubmitted)
}

func TestSubmitCredential_Manual_EmptyName(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.SubmitCredential(context.Background(), "", []byte("value"))
	assert.ErrorIs(t, err, ErrEmptyCredentialName)
}

func TestSubmitCredential_Manual_EmptyValue(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.SubmitCredential(context.Background(), "key", []byte{})
	assert.ErrorIs(t, err, ErrEmptyCredentialValue)
}

func TestSubmitCredential_Manual_NilValue(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.SubmitCredential(context.Background(), "key", nil)
	assert.ErrorIs(t, err, ErrEmptyCredentialValue)
}

// --- DeleteCredential tests (manual) ---

func TestDeleteCredential_Manual_Success(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("value")))
	require.NoError(t, svc.DeleteCredential(ctx, "key"))

	// After deletion, a retrieve should block (no credential exists).
	// Use a short timeout context to verify deletion.
	timeoutCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	_, err = svc.retrieveBytes(timeoutCtx, "key")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDeleteCredential_Manual_NotFound(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.DeleteCredential(context.Background(), "nonexistent")
	assert.ErrorIs(t, err, ErrCredentialNotFound)
}

func TestDeleteCredential_Manual_EmptyName(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	err = svc.DeleteCredential(context.Background(), "")
	assert.ErrorIs(t, err, ErrEmptyCredentialName)
}

// --- DeleteCredential tests (barrier) ---

func TestDeleteCredential_Barrier_Success(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "key", []byte("value")))
	require.NoError(t, svc.DeleteCredential(ctx, "key"))

	_, err = svc.retrieveBytes(ctx, "key")
	assert.ErrorIs(t, err, ErrCredentialNotFound)
}

// --- Strategy / AutoUnsealAvailable tests ---

func TestStrategy_Manual(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	assert.Equal(t, "manual", svc.Strategy())
}

func TestStrategy_Barrier(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)
	assert.Equal(t, "barrier", svc.Strategy())
}

func TestAutoUnsealAvailable_Manual(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	assert.False(t, svc.AutoUnsealAvailable())
}

func TestAutoUnsealAvailable_Barrier(t *testing.T) {
	barrier := newTestBarrier(t)
	defer func() {
		if err := barrier.Close(); err != nil {
			t.Errorf("barrier.Close: %v", err)
		}
	}()

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)
	assert.True(t, svc.AutoUnsealAvailable())
}

// --- Concurrent access tests ---

func TestStoreCredential_Manual_ConcurrentAccess(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	const goroutines = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := range goroutines {
		go func(n int) {
			defer wg.Done()
			name := "key"
			value := []byte("value")
			_ = svc.StoreCredential(ctx, name, value)
			_, _ = svc.retrieveBytes(ctx, name)
			_ = n
		}(i)
	}

	wg.Wait()
}

func TestSubmitCredential_Manual_MultipleWaiters(t *testing.T) {
	svc, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)

	ctx := context.Background()
	const numWaiters = 5
	registered := make(chan struct{}, numWaiters)
	svc.testHooks.afterWaiterRegistered = func() { registered <- struct{}{} }
	results := make([][]byte, numWaiters)
	errs := make([]error, numWaiters)
	var wg sync.WaitGroup
	wg.Add(numWaiters)

	for i := range numWaiters {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = svc.retrieveBytes(ctx, "shared")
		}(i)
	}

	for range numWaiters {
		<-registered
	}

	require.NoError(t, svc.SubmitCredential(ctx, "shared", []byte("broadcast")))

	wg.Wait()

	for i := range numWaiters {
		assert.NoError(t, errs[i], "waiter %d error", i)
		assert.Equal(t, []byte("broadcast"), results[i], "waiter %d value", i)
	}
}
