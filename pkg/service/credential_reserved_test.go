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
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const reservedTestPrefix = "host-app/"

// reservedVerbs is every credential verb that takes a name.
var reservedVerbs = map[string]func(context.Context, *CredentialService, string) error{
	"CredentialStore": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialStore(ctx, name, []byte("v"))
	},
	"CredentialRetrieveBuffer": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialRetrieveBuffer(ctx, name)
		return err
	},
	"CredentialSubmit": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialSubmit(ctx, name, []byte("v"))
	},
	"CredentialDelete": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialDelete(ctx, name)
	},
	"CredentialRotate": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialRotate(ctx, name, credentials.RotateOptions{NewValue: []byte("v2")})
		return err
	},
	"CredentialRetrieveVersionBuffer": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialRetrieveVersionBuffer(ctx, name, 1)
		return err
	},
	"CredentialListVersions": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialListVersions(ctx, name)
		return err
	},
	"CredentialGCExpired": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialGCExpired(ctx, name)
		return err
	},
	"CredentialSetRotationPolicy": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialSetRotationPolicy(ctx, name, credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1})
	},
	"CredentialRotationPolicy": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialRotationPolicy(ctx, name)
		return err
	},
	"CredentialResolveMigrationConflict": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialResolveMigrationConflict(ctx, name, credentials.MigrationDiscard)
	},
	"CredentialSoftDelete": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialSoftDelete(ctx, name)
	},
	"CredentialUndelete": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialUndelete(ctx, name)
	},
	"CredentialDestroyVersions": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialDestroyVersions(ctx, name)
	},
	"CredentialSetMetadata": func(ctx context.Context, s *CredentialService, name string) error {
		return s.CredentialSetMetadata(ctx, name, map[string]string{"k": "v"})
	},
	"CredentialDescribe": func(ctx context.Context, s *CredentialService, name string) error {
		_, err := s.CredentialDescribe(ctx, name)
		return err
	},
}

// newReservedFixture returns a service that reserves reservedTestPrefix, the
// core service the hosting program's handle writes through, and the context
// of an administrator: the service refuses by name, whoever calls.
func newReservedFixture(t *testing.T) (*tenantCredentialFixture, *CredentialService, context.Context) {
	t.Helper()
	f := newTenantCredentialFixture(t, credentials.WithReservedPrefixes("other/", reservedTestPrefix))
	svc := f.svc.(*CredentialService)
	require.NoError(t, svc.creds.StoreCredential(f.system, reservedTestPrefix+"key", []byte("host")))
	admin := auth.WithIdentity(f.system, &auth.Identity{Subject: "root", Roles: []string{"admin"}})
	return f, svc, admin
}

func TestReservedCredentialNames_EveryVerbRefused(t *testing.T) {
	f, svc, admin := newReservedFixture(t)

	// A verb added to either interface must join the table.
	for _, iface := range []reflect.Type{reflect.TypeFor[CredentialServicer](), reflect.TypeFor[CredentialLifecycleServicer]()} {
		for i := range iface.NumMethod() {
			m := iface.Method(i)
			if m.Type.NumIn() > 1 && m.Type.In(1).Kind() == reflect.String {
				assert.Contains(t, reservedVerbs, m.Name)
			}
		}
	}

	systemByName := tenant.WithTenantID(admin, tenantid.System)
	for verb, call := range reservedVerbs {
		for _, ctx := range []context.Context{admin, systemByName} {
			err := call(ctx, svc, reservedTestPrefix+"key")
			require.ErrorIs(t, err, credentials.ErrReservedCredentialName, verb)
			var typed *credentials.ReservedCredentialNameError
			require.ErrorAs(t, err, &typed, verb)
			assert.Equal(t, reservedTestPrefix+"key", typed.Name, verb)
		}
	}
	buf, err := svc.creds.RetrieveCredentialBuffer(f.system, reservedTestPrefix+"key")
	require.NoError(t, err)
	got, err := CredentialWireValue(buf)
	require.NoError(t, err)
	assert.Equal(t, "host", string(got), "a refused verb changed the credential")

	// A name that only resembles the prefix is an ordinary one.
	require.NoError(t, svc.CredentialStore(admin, "host-app", []byte("v")))
}

func TestReservedCredentialNames_SameAnswerForAnUnknownName(t *testing.T) {
	_, svc, admin := newReservedFixture(t)
	for verb, call := range reservedVerbs {
		known := call(admin, svc, reservedTestPrefix+"key")
		unknown := call(admin, svc, reservedTestPrefix+"nil")
		assert.Equal(t, &credentials.ReservedCredentialNameError{Name: reservedTestPrefix + "key"}, known, verb)
		assert.Equal(t, &credentials.ReservedCredentialNameError{Name: reservedTestPrefix + "nil"}, unknown, verb)
	}
	// The store is not read: the answer stands on a node with no store.
	unbound, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, nil,
		testLogger(), credentials.WithReservedPrefixes(reservedTestPrefix))
	require.NoError(t, err)
	err = NewCredentialService(unbound).CredentialDelete(admin, reservedTestPrefix+"key")
	assert.ErrorIs(t, err, credentials.ErrReservedCredentialName)
}

func TestReservedCredentialNames_LeftOutOfLists(t *testing.T) {
	ctx := context.Background()

	t.Run("names", func(t *testing.T) {
		_, svc, admin := newReservedFixture(t)
		require.NoError(t, svc.CredentialStore(admin, "db", []byte("v")))
		names, err := svc.CredentialList(admin)
		require.NoError(t, err)
		assert.Equal(t, []string{"db"}, names)
	})

	// migrating returns a service whose node-local barrier still holds the
	// old records of a reserved and an ordinary name.
	migrating := func(t *testing.T) (*CredentialService, credentials.Store) {
		t.Helper()
		barrier, _ := newTestSoftwareBarrier(t)
		require.NoError(t, barrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))))
		kv, err := newMemoryHomes().HomeStore(ctx, "any")
		require.NoError(t, err)
		home, err := credentials.NewKVStore(kv)
		require.NoError(t, err)
		live, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, home, testLogger())
		require.NoError(t, err)
		for _, name := range []string{"db", reservedTestPrefix + "key"} {
			require.NoError(t, live.StoreCredential(ctx, name, []byte("replicated")))
			require.NoError(t, barrier.Put(ctx, "credentials/"+name, []byte("node-local")))
		}
		inner, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, home, testLogger(),
			credentials.WithLegacyStore(barrier), credentials.WithReservedPrefixes(reservedTestPrefix))
		require.NoError(t, err)
		return NewCredentialService(inner).(*CredentialService), home
	}

	t.Run("migration conflicts", func(t *testing.T) {
		svc, _ := migrating(t)
		all, err := svc.creds.ListMigrationConflicts(ctx)
		require.NoError(t, err)
		require.Len(t, all, 2)
		conflicts, err := svc.CredentialMigrationConflicts(ctx)
		require.NoError(t, err)
		require.Len(t, conflicts, 1)
		assert.Equal(t, "db", conflicts[0].Name)
	})

	t.Run("a failed migration withholds the name", func(t *testing.T) {
		svc, home := migrating(t)
		require.NoError(t, home.Put(ctx, credentials.MigrationClaimPrefix+reservedTestPrefix+"key", []byte("{")))
		_, err := svc.CredentialList(ctx)
		require.ErrorIs(t, err, credentials.ErrCorruptMigrationClaim)
		assert.NotContains(t, err.Error(), reservedTestPrefix)
	})

	t.Run("scheduled rotation", func(t *testing.T) {
		f, svc, _ := newReservedFixture(t)
		policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
		require.NoError(t, svc.creds.SetRotationPolicy(f.system, reservedTestPrefix+"key", policy))
		// No value source is configured, so the due rotation fails.
		_, err := svc.CredentialRotateDue(f.system, time.Now().Add(2*time.Hour))
		require.ErrorIs(t, err, credentials.ErrNoRotationValueSource)
		assert.NotContains(t, err.Error(), reservedTestPrefix)
		var rotation *credentials.RotationError
		require.ErrorAs(t, err, &rotation)
		assert.NotContains(t, rotation.Name, reservedTestPrefix)
	})
}

func TestReservedCredentialNames_TenantStoreNotAffected(t *testing.T) {
	f, svc, _ := newReservedFixture(t)
	name := reservedTestPrefix + "key"
	require.NoError(t, svc.CredentialStore(f.acme, name, []byte("acme")))
	assert.Equal(t, "acme", retrieveTenantCredential(f.acme, t, svc, name))
	names, err := svc.CredentialList(f.acme)
	require.NoError(t, err)
	assert.Equal(t, []string{name}, names)
	for verb, call := range reservedVerbs {
		assert.NotErrorIs(t, call(f.acme, svc, name), credentials.ErrReservedCredentialName, verb)
	}
}

// A service principal's secret and a credential of the same name do not meet:
// every name a caller chose, those that look like the secret's reference or its
// key included, stays listed, readable, rotatable and deletable, in the system
// store and in a tenant's, and none of that touches the secret.
func TestServicePrincipalSecrets_NoNameReachesThem(t *testing.T) {
	const ref = "id-1/cred-1"
	f := newTenantCredentialFixture(t)
	svc := f.svc.(*CredentialService)
	own := NewServicePrincipalSecrets(svc)
	require.NotNil(t, own)
	for store, ctx := range map[string]context.Context{"system": f.system, "tenant": f.acme} {
		t.Run(store, func(t *testing.T) {
			require.NoError(t, own.CredentialStore(ctx, ref, []byte("s3cret")))
			strategy, err := own.CredentialStrategy(ctx)
			require.NoError(t, err)
			assert.Equal(t, credentials.StrategyBarrier, strategy)
			for _, name := range []string{ref, credentials.ServicePrincipalKeyPrefix + ref, "__sys:service-principal/" + ref} {
				_, err := svc.CredentialRetrieveBuffer(ctx, name)
				require.ErrorIs(t, err, credentials.ErrCredentialNotFound, name)
				require.NoError(t, svc.CredentialStore(ctx, name, []byte("mine")), name)
				names, err := svc.CredentialList(ctx)
				require.NoError(t, err)
				assert.Equal(t, []string{name}, names)
				_, err = svc.CredentialRotate(ctx, name, credentials.RotateOptions{NewValue: []byte("mine-2")})
				require.NoError(t, err, name)
				assert.Equal(t, "mine-2", retrievedValue(t, ctx, svc, name))
				require.NoError(t, svc.CredentialDelete(ctx, name), name)
				assert.Equal(t, "s3cret", retrievedValue(t, ctx, own, ref), "a verb on %q changed the secret", name)
			}
			require.NoError(t, own.CredentialDelete(ctx, ref))
			_, err = own.CredentialRetrieveBuffer(ctx, ref)
			require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
			require.ErrorIs(t, own.CredentialDelete(ctx, ref), credentials.ErrCredentialNotFound)
		})
	}
}

// retrievedValue reads name through from.
func retrievedValue(t *testing.T, ctx context.Context, from interface {
	CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error)
}, name string) string {
	t.Helper()
	buf, err := from.CredentialRetrieveBuffer(ctx, name)
	require.NoError(t, err)
	got, err := CredentialWireValue(buf)
	require.NoError(t, err)
	return string(got)
}

// A tenant's secret is not in another tenant's store.
func TestServicePrincipalSecrets_StayInTheirTenant(t *testing.T) {
	f := newTenantCredentialFixture(t)
	own := NewServicePrincipalSecrets(f.svc)
	require.NoError(t, own.CredentialStore(f.acme, "id/cred", []byte("s3cret")))
	_, err := own.CredentialRetrieveBuffer(f.system, "id/cred")
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	require.ErrorIs(t, own.CredentialDelete(f.system, "id/cred"), credentials.ErrCredentialNotFound)
	assert.Equal(t, "s3cret", retrievedValue(t, f.acme, own, "id/cred"))
}

func TestNewServicePrincipalSecrets_NoService(t *testing.T) {
	assert.Nil(t, NewServicePrincipalSecrets(nil))
	assert.Nil(t, NewServicePrincipalSecrets((*CredentialService)(nil)))
}
