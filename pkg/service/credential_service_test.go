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

package service

import (
	"context"
	"errors"
	"strings"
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

func TestCredentialService_SetRotationPolicy_RoundTrips(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))

	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}
	require.NoError(t, svc.CredentialSetRotationPolicy(ctx, "db", policy))

	status, err := svc.CredentialRotationPolicy(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, policy, status.Policy)
	assert.False(t, status.NextRotation.IsZero(), "an enabled policy is scheduled")
}

// metaReadHookStore runs hook after every read of a credential metadata
// record, outside any read the hook itself makes: a SetRotationPolicy that
// lands between any two metadata reads of one CredentialRotationPolicy.
type metaReadHookStore struct {
	credentials.Store
	hook    func()
	running bool
}

func (s *metaReadHookStore) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := s.Store.Get(ctx, key)
	if s.hook != nil && !s.running && strings.HasPrefix(key, credentials.MetaKeyPrefix) {
		s.running = true
		s.hook()
		s.running = false
	}
	return v, err
}

// TestCredentialService_RotationPolicy_OneRecordUnderAConcurrentUpdate pins
// that CredentialRotationPolicy reports the policy and its schedule from
// one metadata record: a SetRotationPolicy that toggles the policy after
// every metadata read never yields an enabled policy with no next rotation,
// or a disabled one with a next rotation.
func TestCredentialService_RotationPolicy_OneRecordUnderAConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	barrier, _ := newTestSoftwareBarrier(t)
	require.NoError(t, barrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("my-secret"))))
	store := &metaReadHookStore{Store: barrier}
	inner, err := credentials.NewCredentialService(
		&credentials.Config{Strategy: credentials.StrategyBarrier}, store, testLogger())
	require.NoError(t, err)
	svc := NewCredentialService(inner)

	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))
	enabled := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}
	disabled := credentials.RotationPolicy{Enabled: false, Interval: time.Hour, RetainVersions: 2}
	require.NoError(t, svc.CredentialSetRotationPolicy(ctx, "db", enabled))

	on := true
	store.hook = func() {
		next := disabled
		if !on {
			next = enabled
		}
		require.NoError(t, inner.SetRotationPolicy(ctx, "db", next))
		on = !on
	}
	for range 4 {
		status, err := svc.CredentialRotationPolicy(ctx, "db")
		require.NoError(t, err)
		assert.Equal(t, status.Policy.Enabled, !status.NextRotation.IsZero(),
			"policy %+v with next rotation %v is a status no record held", status.Policy, status.NextRotation)
	}
}

func TestCredentialService_SetRotationPolicy_InvalidRefused(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))

	err := svc.CredentialSetRotationPolicy(ctx, "db", credentials.RotationPolicy{Enabled: true})
	var invalid *credentials.InvalidRotationPolicyError
	assert.True(t, errors.As(err, &invalid), "err = %v", err)
}

func TestCredentialService_RotationPolicy_UnknownNameNotFound(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	_, err := svc.CredentialRotationPolicy(context.Background(), "missing")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

func TestCredentialService_RotationPolicy_UnsetIsZero(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))

	status, err := svc.CredentialRotationPolicy(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, credentials.RotationPolicy{}, status.Policy)
	assert.True(t, status.NextRotation.IsZero())
}

func TestCredentialService_CredentialRotateDue_NoSourceReportsDue(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t).(*CredentialService)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))
	require.NoError(t, svc.CredentialSetRotationPolicy(ctx, "db",
		credentials.RotationPolicy{Enabled: true, Interval: time.Minute, RetainVersions: 1}))

	n, err := svc.CredentialRotateDue(ctx, time.Now().Add(time.Hour))
	assert.Zero(t, n)
	assert.ErrorIs(t, err, credentials.ErrNoRotationValueSource)
}

func TestCredentialService_CredentialRotateDue_NothingDue(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t).(*CredentialService)
	ctx := context.Background()
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("v1")))

	n, err := svc.CredentialRotateDue(ctx, time.Now())
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestCredentialRotationPolicyFromWire_Parses(t *testing.T) {
	got, err := CredentialRotationPolicyFromWire(true, "720h", 2)
	require.NoError(t, err)
	assert.Equal(t, credentials.RotationPolicy{Enabled: true, Interval: 720 * time.Hour, RetainVersions: 2}, got)

	got, err = CredentialRotationPolicyFromWire(false, "", 0)
	require.NoError(t, err)
	assert.Equal(t, credentials.RotationPolicy{}, got)
}

func TestCredentialRotationPolicyFromWire_BadIntervalRefused(t *testing.T) {
	_, err := CredentialRotationPolicyFromWire(true, "monthly", 1)
	var invalid *credentials.InvalidRotationPolicyError
	require.True(t, errors.As(err, &invalid), "err = %v", err)
	assert.Contains(t, invalid.Error(), "monthly")
}

func TestCredentialRotationPolicyStatus_WireForm(t *testing.T) {
	next := time.Date(2026, 11, 1, 12, 0, 0, 0, time.FixedZone("x", 3600))
	s := &CredentialRotationPolicyStatus{
		Policy:       credentials.RotationPolicy{Enabled: true, Interval: 90 * time.Minute, RetainVersions: 1},
		NextRotation: next,
	}
	assert.Equal(t, "1h30m0s", s.WireInterval())
	assert.Equal(t, "2026-11-01T11:00:00Z", s.WireNextRotation())

	unset := &CredentialRotationPolicyStatus{}
	assert.Equal(t, "0s", unset.WireInterval())
	assert.Empty(t, unset.WireNextRotation())
}
