// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// newTestCredentialService creates a CredentialServicer backed by the
// manual strategy for unit testing.
func newTestCredentialServiceSvc(t *testing.T) CredentialServicer {
	t.Helper()
	cfg := &credentials.Config{Strategy: credentials.StrategyManual}
	inner, err := credentials.NewCredentialService(cfg, nil, testLogger())
	require.NoError(t, err)
	return NewCredentialService(inner)
}

// newTestBarrierCredentialServiceSvc creates a CredentialServicer backed by
// the barrier strategy, over an initialized and unsealed in-memory
// StorageBarrier, for unit testing.
func newTestBarrierCredentialServiceSvc(t *testing.T) CredentialServicer {
	t.Helper()
	barrier, _ := newTestSoftwareBarrier(t)
	ctx := context.Background()
	require.NoError(t, barrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("my-secret"))))
	cfg := &credentials.Config{Strategy: credentials.StrategyBarrier}
	inner, err := credentials.NewCredentialService(cfg, barrier, testLogger())
	require.NoError(t, err)
	return NewCredentialService(inner)
}

// retrieveBytesFrom retrieves the current value through the Buffer API and
// copies it out for assertions, so tests exercise the supported path rather
// than the deprecated []byte method.
func retrieveBytesFrom(ctx context.Context, svc CredentialServicer, name string) ([]byte, error) {
	buf, err := svc.CredentialRetrieveBuffer(ctx, name)
	if err != nil {
		return nil, err
	}
	return CredentialWireValue(buf)
}

// retrieveVersionFrom is retrieveBytes for a specific version, on any servicer.
func retrieveVersionFrom(ctx context.Context, svc CredentialServicer, name string, version uint64) ([]byte, error) {
	buf, err := svc.CredentialRetrieveVersionBuffer(ctx, name, version)
	if err != nil {
		return nil, err
	}
	return CredentialWireValue(buf)
}

// TestCredentialService_CredentialDelete_RemovesAllVersions_Barrier verifies
// the service-layer pass-through for the blocker fix: after a rotation with
// a nonzero grace period, deleting a credential through the
// CredentialServicer interface must make every historical version
// unretrievable, not just the current value. The underlying fix lives in
// pkg/credentials; this test confirms it is visible through the one
// chokepoint every transport (REST, gRPC, QUIC, MCP, embedded, unix) routes
// through.
func TestCredentialService_CredentialDelete_RemovesAllVersions_Barrier(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()

	require.NoError(t, svc.CredentialStore(ctx, "k", []byte("v1")))
	_, err := svc.CredentialRotate(ctx, "k", credentials.RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	})
	require.NoError(t, err)
	_, err = svc.CredentialRotate(ctx, "k", credentials.RotateOptions{
		NewValue:    []byte("v3"),
		GracePeriod: time.Hour,
	})
	require.NoError(t, err)

	versions, err := svc.CredentialListVersions(ctx, "k")
	require.NoError(t, err)
	require.Len(t, versions, 3, "current v3 plus grace-period v1 and v2")

	require.NoError(t, svc.CredentialDelete(ctx, "k"))

	_, err = retrieveBytesFrom(ctx, svc, "k")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)

	for _, v := range []uint64{1, 2, 3} {
		_, err := retrieveVersionFrom(ctx, svc, "k", v)
		assert.Error(t, err, "version %d must not be retrievable after delete", v)
	}

	_, err = svc.CredentialListVersions(ctx, "k")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

func TestNewCredentialService(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	assert.NotNil(t, svc)
}

func TestCredentialService_CredentialStrategy_Manual(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	strategy, err := svc.CredentialStrategy(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "manual", strategy)
}

func TestCredentialService_CredentialStore_Success(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "test-cred", []byte("secret-value"))
	require.NoError(t, err)
}

func TestCredentialService_CredentialStore_EmptyName(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "", []byte("secret-value"))
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialName)
}

func TestCredentialService_CredentialStore_WhitespaceName(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "   ", []byte("secret-value"))
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialName)
}

func TestCredentialService_CredentialStore_EmptyValue(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "test-cred", []byte{})
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialValue)
}

func TestCredentialService_CredentialStore_NilValue(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "test-cred", nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialValue)
}

func TestCredentialService_CredentialRetrieve_AfterStore(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "my-secret", []byte("my-value"))
	require.NoError(t, err)

	val, err := retrieveBytesFrom(ctx, svc, "my-secret")
	require.NoError(t, err)
	assert.Equal(t, []byte("my-value"), val)
}

func TestCredentialService_CredentialRetrieve_EmptyName(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	_, err := retrieveBytesFrom(ctx, svc, "")
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialName)
}

func TestCredentialService_CredentialSubmit_Success(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialSubmit(ctx, "submit-cred", []byte("submitted-value"))
	require.NoError(t, err)

	// After submit, the credential should be retrievable.
	val, err := retrieveBytesFrom(ctx, svc, "submit-cred")
	require.NoError(t, err)
	assert.Equal(t, []byte("submitted-value"), val)
}

func TestCredentialService_CredentialSubmit_EmptyName(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialSubmit(ctx, "", []byte("value"))
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialName)
}

func TestCredentialService_CredentialSubmit_EmptyValue(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialSubmit(ctx, "test-cred", []byte{})
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialValue)
}

func TestCredentialService_CredentialSubmit_AlreadySubmitted(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialSubmit(ctx, "dup-cred", []byte("first"))
	require.NoError(t, err)

	err = svc.CredentialSubmit(ctx, "dup-cred", []byte("second"))
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrCredentialAlreadySubmitted)
}

func TestCredentialService_CredentialDelete_Success(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "delete-me", []byte("value"))
	require.NoError(t, err)

	err = svc.CredentialDelete(ctx, "delete-me")
	require.NoError(t, err)
}

func TestCredentialService_CredentialDelete_NotFound(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialDelete(ctx, "nonexistent")
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

func TestCredentialService_CredentialDelete_EmptyName(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialDelete(ctx, "")
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrEmptyCredentialName)
}

func TestCredentialService_CredentialRetrieve_AfterDelete(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	// Store, then delete, then try to retrieve via a blocking call with cancel.
	err := svc.CredentialStore(ctx, "temp-cred", []byte("value"))
	require.NoError(t, err)

	err = svc.CredentialDelete(ctx, "temp-cred")
	require.NoError(t, err)

	// Retrieve on deleted credential should block until context cancels
	// (manual strategy). Use a cancelled context to avoid blocking.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()

	_, err = retrieveBytesFrom(cancelCtx, svc, "temp-cred")
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestCredentialService_CredentialSubmit_ThenRetrieve(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	// Submit stores the credential and notifies waiters.
	err := svc.CredentialSubmit(ctx, "submit-retrieve", []byte("submitted"))
	require.NoError(t, err)

	val, err := retrieveBytesFrom(ctx, svc, "submit-retrieve")
	require.NoError(t, err)
	assert.Equal(t, []byte("submitted"), val)
}

func TestCredentialService_CredentialStore_MultipleDifferentNames(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	names := []string{"cred-a", "cred-b", "cred-c"}
	for _, name := range names {
		err := svc.CredentialStore(ctx, name, []byte("value-"+name))
		require.NoError(t, err)
	}

	for _, name := range names {
		val, err := retrieveBytesFrom(ctx, svc, name)
		require.NoError(t, err)
		assert.Equal(t, []byte("value-"+name), val)
	}
}

func TestCredentialService_CredentialDelete_DoubleDelete(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	err := svc.CredentialStore(ctx, "double-del", []byte("value"))
	require.NoError(t, err)

	err = svc.CredentialDelete(ctx, "double-del")
	require.NoError(t, err)

	err = svc.CredentialDelete(ctx, "double-del")
	require.Error(t, err)
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

func TestCredentialService_CredentialRetrieve_CancelledContext(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// Retrieve on a non-existent credential with a cancelled context
	// should return the context error immediately.
	_, err := retrieveBytesFrom(cancelCtx, svc, "never-stored")
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestCredentialService_CredentialStore_BinaryValue(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()

	binaryVal := []byte{0x00, 0x01, 0xFF, 0xFE, 0xAB, 0xCD}
	err := svc.CredentialStore(ctx, "binary-cred", binaryVal)
	require.NoError(t, err)

	val, err := retrieveBytesFrom(ctx, svc, "binary-cred")
	require.NoError(t, err)
	assert.Equal(t, binaryVal, val)
}

// bufferValue reads buf's value inside its own borrow and destroys it.
func bufferValue(t *testing.T, buf *secure.Buffer) string {
	t.Helper()
	require.NotNil(t, buf)
	defer buf.Destroy()
	var value string
	require.NoError(t, buf.WithBytes(func(b []byte) error {
		value = string(b)
		return nil
	}))
	return value
}

func TestCredentialService_CredentialRetrieveBuffer_Manual(t *testing.T) {
	svc := newTestCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "k", []byte("manual-value")))

	buf, err := svc.CredentialRetrieveBuffer(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, "manual-value", bufferValue(t, buf))
}

func TestCredentialService_CredentialRetrieveBuffer_Barrier(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "k", []byte("barrier-value")))

	buf, err := svc.CredentialRetrieveBuffer(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, "barrier-value", bufferValue(t, buf))
}

func TestCredentialService_CredentialRetrieveBuffer_NotFound(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)

	buf, err := svc.CredentialRetrieveBuffer(context.Background(), "absent")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	assert.Nil(t, buf)
}

func TestCredentialService_CredentialRetrieveVersionBuffer_CurrentAndGraced(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "k", []byte("old")))
	_, err := svc.CredentialRotate(ctx, "k", credentials.RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Hour,
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		version uint64
		want    string
	}{{0, "new"}, {2, "new"}, {1, "old"}} {
		buf, err := svc.CredentialRetrieveVersionBuffer(ctx, "k", tc.version)
		require.NoError(t, err, "version %d", tc.version)
		assert.Equal(t, tc.want, bufferValue(t, buf), "version %d", tc.version)
	}
}

func TestCredentialService_CredentialRetrieveVersionBuffer_UnknownVersion(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "k", []byte("v")))

	buf, err := svc.CredentialRetrieveVersionBuffer(ctx, "k", 99)
	assert.ErrorIs(t, err, credentials.ErrVersionNotFound)
	assert.Nil(t, buf)
}

func TestCredentialWireValue_CopiesOutAndDestroysBuffer(t *testing.T) {
	buf, err := secure.NewBufferFromBytes([]byte("wire-value"))
	require.NoError(t, err)

	value, err := CredentialWireValue(buf)
	require.NoError(t, err)
	assert.Equal(t, "wire-value", string(value))
	assert.Error(t, buf.WithBytes(func([]byte) error { return nil }),
		"CredentialWireValue must destroy the buffer it copied out of")
}

func TestCredentialWireValue_NilBufferIsAnError(t *testing.T) {
	value, err := CredentialWireValue(nil)
	assert.Error(t, err)
	assert.Nil(t, value)
}

func TestCredentialWireValue_DestroysBufferOnCopyFailure(t *testing.T) {
	buf, err := secure.NewBufferFromBytes([]byte("gone"))
	require.NoError(t, err)
	buf.Destroy()

	value, err := CredentialWireValue(buf)
	assert.Error(t, err, "a destroyed buffer cannot be copied out of")
	assert.Nil(t, value)
}
