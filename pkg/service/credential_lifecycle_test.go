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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// notLifecycleServicer is a CredentialServicer that does not serve the
// lifecycle verbs.
type notLifecycleServicer struct{ CredentialServicer }

func newLifecycleSvc(t *testing.T) *CredentialService {
	t.Helper()
	svc, ok := newTestBarrierCredentialServiceSvc(t).(*CredentialService)
	require.True(t, ok)
	return svc
}

func TestCredentialLifecycle_ServiceServesTheVerbs(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	lc, err := CredentialLifecycle(svc)
	require.NoError(t, err)
	assert.Same(t, svc, lc)
}

func TestCredentialLifecycle_OtherServicerIsNotSupported(t *testing.T) {
	lc, err := CredentialLifecycle(notLifecycleServicer{})
	assert.Nil(t, lc)
	assert.ErrorIs(t, err, credentials.ErrStrategyNotSupported)
}

func TestCredentialService_Lifecycle_RoundTrip(t *testing.T) {
	svc := newLifecycleSvc(t)
	ctx := context.Background()

	require.NoError(t, svc.CredentialStore(ctx, "db-pass", []byte("v1")))
	_, err := svc.CredentialRotate(ctx, "db-pass", credentials.RotateOptions{NewValue: []byte("v2")})
	require.NoError(t, err)

	require.NoError(t, svc.CredentialSetMetadata(ctx, "db-pass", map[string]string{"owner": "ops"}))
	info, err := svc.CredentialDescribe(ctx, "db-pass")
	require.NoError(t, err)
	assert.Equal(t, "db-pass", info.Name)
	assert.Equal(t, uint64(2), info.CurrentVersion)
	assert.True(t, info.DeletedAt.IsZero())
	assert.Equal(t, map[string]string{"owner": "ops"}, info.Metadata)

	require.NoError(t, svc.CredentialSoftDelete(ctx, "db-pass"))
	_, err = svc.CredentialRetrieveBuffer(ctx, "db-pass")
	assert.ErrorIs(t, err, credentials.ErrCredentialDeleted)
	info, err = svc.CredentialDescribe(ctx, "db-pass")
	require.NoError(t, err)
	assert.False(t, info.DeletedAt.IsZero())

	require.NoError(t, svc.CredentialUndelete(ctx, "db-pass"))
	buf, err := svc.CredentialRetrieveBuffer(ctx, "db-pass")
	require.NoError(t, err)
	got, err := CredentialWireValue(buf)
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), got)

	// A rotation without grace keeps only the current version.
	assert.Error(t, svc.CredentialDestroyVersions(ctx, "db-pass", 1))
	require.NoError(t, svc.CredentialDestroyVersions(ctx, "db-pass"))
	info, err = svc.CredentialDescribe(ctx, "db-pass")
	require.NoError(t, err)
	assert.Contains(t, info.Destroyed, uint64(2))
	_, err = svc.CredentialRetrieveBuffer(ctx, "db-pass")
	assert.Error(t, err)

	require.NoError(t, svc.CredentialSetMetadata(ctx, "db-pass", map[string]string{}))
	info, err = svc.CredentialDescribe(ctx, "db-pass")
	require.NoError(t, err)
	assert.Empty(t, info.Metadata)
}

func TestCredentialService_Lifecycle_UnknownNameNotFound(t *testing.T) {
	svc := newLifecycleSvc(t)
	ctx := context.Background()
	assert.Error(t, svc.CredentialSoftDelete(ctx, "missing"))
	assert.Error(t, svc.CredentialUndelete(ctx, "missing"))
	assert.Error(t, svc.CredentialDestroyVersions(ctx, "missing"))
	assert.Error(t, svc.CredentialSetMetadata(ctx, "missing", map[string]string{"a": "b"}))
	_, err := svc.CredentialDescribe(ctx, "missing")
	assert.Error(t, err)
}

// An unbound tenant has no credential store: every lifecycle verb refuses
// before touching one.
func TestCredentialService_Lifecycle_UnboundTenantRefuses(t *testing.T) {
	svc := newLifecycleSvc(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	verbs := map[string]func() error{
		"soft-delete": func() error { return svc.CredentialSoftDelete(ctx, "n") },
		"undelete":    func() error { return svc.CredentialUndelete(ctx, "n") },
		"destroy":     func() error { return svc.CredentialDestroyVersions(ctx, "n", 1) },
		"metadata":    func() error { return svc.CredentialSetMetadata(ctx, "n", nil) },
		"describe": func() error {
			info, err := svc.CredentialDescribe(ctx, "n")
			assert.Nil(t, info)
			return err
		},
	}
	for name, verb := range verbs {
		t.Run(name, func(t *testing.T) {
			var unsupported *CapabilityUnsupportedError
			assert.True(t, errors.As(verb(), &unsupported), "want *CapabilityUnsupportedError")
		})
	}
}
