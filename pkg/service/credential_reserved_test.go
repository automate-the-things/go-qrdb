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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// TestCredentialService_ReservedNames: a service principal's secret is out of
// reach of every credential verb that takes a name, and of the list, while
// the node's own view reads, writes and deletes it and nothing else.
func TestCredentialService_ReservedNames(t *testing.T) {
	ctx := t.Context()
	svc := newTestBarrierCredentialServiceSvc(t)
	own := NewReservedCredentials(svc)
	require.NotNil(t, own)
	const name = credentials.ServicePrincipalNamePrefix + "id-1/cred-1"
	require.NoError(t, own.CredentialStore(ctx, name, []byte("s3cret")))
	require.NoError(t, svc.CredentialStore(ctx, "db", []byte("other")))

	for verb, call := range map[string]func(context.Context, string) error{
		"store":  func(ctx context.Context, n string) error { return svc.CredentialStore(ctx, n, []byte("x")) },
		"submit": func(ctx context.Context, n string) error { return svc.CredentialSubmit(ctx, n, []byte("x")) },
		"delete": svc.CredentialDelete,
		"retrieve": func(ctx context.Context, n string) error {
			_, err := svc.CredentialRetrieveBuffer(ctx, n)
			return err
		},
		"retrieve version": func(ctx context.Context, n string) error {
			_, err := svc.CredentialRetrieveVersionBuffer(ctx, n, 1)
			return err
		},
		"rotate": func(ctx context.Context, n string) error {
			_, err := svc.CredentialRotate(ctx, n, credentials.RotateOptions{NewValue: []byte("x")})
			return err
		},
		"list versions": func(ctx context.Context, n string) error {
			_, err := svc.CredentialListVersions(ctx, n)
			return err
		},
		"gc": func(ctx context.Context, n string) error {
			_, err := svc.CredentialGCExpired(ctx, n)
			return err
		},
		"set policy": func(ctx context.Context, n string) error {
			return svc.CredentialSetRotationPolicy(ctx, n, credentials.RotationPolicy{Enabled: true, Interval: time.Hour})
		},
		"policy": func(ctx context.Context, n string) error {
			_, err := svc.CredentialRotationPolicy(ctx, n)
			return err
		},
	} {
		t.Run(verb, func(t *testing.T) {
			var refused *ReservedCredentialNameError
			err := call(ctx, name)
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, name, refused.Name)
			assert.NotEmpty(t, refused.Error())
			require.ErrorIs(t, err, ErrNotStored)
		})
	}

	names, err := svc.CredentialList(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"db"}, names)

	buf, err := own.CredentialRetrieveBuffer(ctx, name)
	require.NoError(t, err)
	got, err := CredentialWireValue(buf)
	require.NoError(t, err)
	assert.Equal(t, "s3cret", string(got), "a refused verb changed the secret")
	strategy, err := own.CredentialStrategy(ctx)
	require.NoError(t, err)
	assert.Equal(t, credentials.StrategyBarrier, strategy)

	var unreserved *UnreservedCredentialNameError
	require.ErrorAs(t, own.CredentialStore(ctx, "db", []byte("x")), &unreserved)
	assert.NotEmpty(t, unreserved.Error())
	_, err = own.CredentialRetrieveBuffer(ctx, "db")
	require.ErrorAs(t, err, &unreserved)
	require.ErrorAs(t, own.CredentialDelete(ctx, "db"), &unreserved)

	require.NoError(t, own.CredentialDelete(ctx, name))
	_, err = own.CredentialRetrieveBuffer(ctx, name)
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

func TestNewReservedCredentials_NoService(t *testing.T) {
	assert.Nil(t, NewReservedCredentials(nil))
	assert.Nil(t, NewReservedCredentials((*CredentialService)(nil)))
}
