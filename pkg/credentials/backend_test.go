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

package credentials_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// describedBackend is a backend with a fixed descriptor whose Open returns
// open's result.
type describedBackend struct {
	d    credentials.BackendDescriptor
	open func(local credentials.Store) (credentials.Store, error)
}

func (b describedBackend) Descriptor() credentials.BackendDescriptor { return b.d }

func (b describedBackend) Open(_ string, local credentials.Store) (credentials.Store, error) {
	if b.open != nil {
		return b.open(local)
	}
	return local, nil
}

// sharedStoreName is a backend registered by this file whose Open passes
// the local store through, but which declares a provider-plaintext class:
// it reads and writes the records a local service wrote, so a test can
// show which versions carry which class.
// typedNilBackend is a Backend whose nil pointer a factory can return: the
// interface is then not nil, but calling it panics.
type typedNilBackend struct{ d credentials.BackendDescriptor }

func (b *typedNilBackend) Descriptor() credentials.BackendDescriptor { return b.d }

func (b *typedNilBackend) Open(_ string, local credentials.Store) (credentials.Store, error) {
	return local, nil
}

const sharedStoreName = "test-shared-plaintext"

var errFactory = errors.New("factory refused")

func init() {
	for name, factory := range map[string]credentials.BackendFactory{
		"test-bad-custody": func(map[string]string) (credentials.Backend, error) {
			return describedBackend{d: credentials.BackendDescriptor{Name: "test-bad-custody", Custody: "operator"}}, nil
		},
		"test-bad-name": func(map[string]string) (credentials.Backend, error) {
			return describedBackend{d: credentials.BackendDescriptor{Name: "other", Custody: credentials.CustodyPlatform}}, nil
		},
		"test-factory-error": func(map[string]string) (credentials.Backend, error) { return nil, errFactory },
		"test-nil-backend":   func(map[string]string) (credentials.Backend, error) { return nil, nil },
		"test-typed-nil-backend": func(map[string]string) (credentials.Backend, error) {
			var b *typedNilBackend
			return b, nil
		},
		"test-open-error": func(map[string]string) (credentials.Backend, error) {
			return describedBackend{
				d:    credentials.BackendDescriptor{Name: "test-open-error", Custody: credentials.CustodyPlatform},
				open: func(credentials.Store) (credentials.Store, error) { return nil, errFactory },
			}, nil
		},
		sharedStoreName: func(map[string]string) (credentials.Backend, error) {
			return describedBackend{d: credentials.BackendDescriptor{
				Name: sharedStoreName, Provider: "test", Custody: credentials.CustodyProviderPlaintext,
			}}, nil
		},
	} {
		if err := credentials.RegisterBackend(name, factory); err != nil {
			panic(err)
		}
	}
}

func TestRegisterBackend_Refusals(t *testing.T) {
	factory := func(map[string]string) (credentials.Backend, error) { return nil, nil }
	for _, tc := range []struct {
		name    string
		backend string
		factory credentials.BackendFactory
	}{
		{name: "empty name", backend: "", factory: factory},
		{name: "nil factory", backend: "test-nil-factory", factory: nil},
		{name: "built-in local", backend: credentials.LocalBackend, factory: factory},
		{name: "already registered", backend: fakeRemoteName, factory: factory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := credentials.RegisterBackend(tc.backend, tc.factory)
			require.ErrorIs(t, err, credentials.ErrInvalidBackend)
			var invalid *credentials.InvalidBackendError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, tc.backend, invalid.Name)
		})
	}
	assert.NotContains(t, credentials.RegisteredBackends(), "test-nil-factory")
}

func TestNewCredentialService_RefusesInvalidBackend(t *testing.T) {
	for _, tc := range []struct {
		backend  string
		strategy string
		cause    error
	}{
		{backend: "test-bad-custody", strategy: credentials.StrategyBarrier},
		{backend: "test-bad-name", strategy: credentials.StrategyBarrier},
		{backend: "test-factory-error", strategy: credentials.StrategyBarrier, cause: errFactory},
		{backend: "test-nil-backend", strategy: credentials.StrategyBarrier},
		{backend: "test-typed-nil-backend", strategy: credentials.StrategyBarrier},
		{backend: fakeRemoteName, strategy: credentials.StrategyManual},
	} {
		t.Run(tc.backend+"/"+tc.strategy, func(t *testing.T) {
			svc, err := credentials.NewCredentialService(&credentials.Config{
				Strategy: tc.strategy, Backend: tc.backend,
				BackendOptions: map[string]string{"deployment": "unused"},
			}, nil, slog.New(slog.DiscardHandler))
			require.Nil(t, svc)
			require.ErrorIs(t, err, credentials.ErrInvalidBackend)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
		})
	}
}

func TestNewCredentialService_DefaultsToLocal(t *testing.T) {
	for _, cfg := range []*credentials.Config{nil, {Strategy: credentials.StrategyBarrier}, {Backend: credentials.LocalBackend}} {
		svc, err := credentials.NewCredentialService(cfg, nil, slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		assert.Equal(t, localDescriptor, svc.Backend())
	}
}

func TestBindStore_BackendOpenFailure(t *testing.T) {
	_, err := credentials.NewCredentialService(&credentials.Config{
		Strategy: credentials.StrategyBarrier, Backend: "test-open-error",
	}, newMemoryStore(t), slog.New(slog.DiscardHandler))
	require.ErrorIs(t, err, errFactory)

	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy: credentials.StrategyBarrier, Backend: "test-open-error",
	}, nil, slog.New(slog.DiscardHandler))
	require.NoError(t, err, "an unbound service opens no store")
	require.ErrorIs(t, svc.BindStore(context.Background(), newMemoryStore(t)), errFactory)
}

// TestCustody_RecordedPerVersion: a record written with no class reads as
// platform; versions a backend writes carry its class, and a version
// moved into the history keeps the class it was written with.
func TestCustody_RecordedPerVersion(t *testing.T) {
	ctx := context.Background()
	shared := newMemoryStore(t)
	local, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier},
		shared, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, local.StoreCredential(ctx, "db", []byte("v1")))

	plain, err := credentials.NewCredentialService(&credentials.Config{
		Strategy: credentials.StrategyBarrier, Backend: sharedStoreName,
	}, shared, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	read, err := plain.ReadCredential(ctx, "db", 0)
	require.NoError(t, err)
	read.Value.Destroy()
	assert.Equal(t, credentials.CustodyPlatform, read.Custody, "a record with no class reads as platform")
	assert.Equal(t, uint64(1), read.Version)

	_, err = plain.RotateCredential(ctx, "db", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	versions, err := local.ListCredentialVersions(ctx, "db")
	require.NoError(t, err)
	byVersion := map[uint64]credentials.CustodyClass{}
	for _, v := range versions {
		byVersion[v.Version] = v.Custody
	}
	assert.Equal(t, map[uint64]credentials.CustodyClass{
		1: credentials.CustodyPlatform,
		2: credentials.CustodyProviderPlaintext,
	}, byVersion)
	for v, want := range byVersion {
		read, err := local.ReadCredential(ctx, "db", v)
		require.NoError(t, err)
		read.Value.Destroy()
		assert.Equal(t, want, read.Custody, "version %d", v)
		assert.Equal(t, localDescriptor, read.Backend)
	}

	// A store through the backend over a record with no class records it.
	require.NoError(t, local.StoreCredential(ctx, "fresh", []byte("v1")))
	require.NoError(t, plain.StoreCredential(ctx, "fresh", []byte("v1b")))
	read, err = local.ReadCredential(ctx, "fresh", 0)
	require.NoError(t, err)
	read.Value.Destroy()
	assert.Equal(t, credentials.CustodyProviderPlaintext, read.Custody)
}

func TestCustody_ManualReadsPlatform(t *testing.T) {
	ctx := context.Background()
	svc, err := credentials.NewCredentialService(nil, nil, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "m", []byte("v1")))
	read, err := svc.ReadCredential(ctx, "m", 0)
	require.NoError(t, err)
	read.Value.Destroy()
	assert.Equal(t, credentials.CustodyPlatform, read.Custody)
	assert.Equal(t, uint64(1), read.Version)

	_, err = svc.RotateCredential(ctx, "m", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	read, err = svc.ReadCredential(ctx, "m", 0)
	require.NoError(t, err)
	read.Value.Destroy()
	assert.Equal(t, uint64(2), read.Version)
	versions, err := svc.ListCredentialVersions(ctx, "m")
	require.NoError(t, err)
	for _, v := range versions {
		assert.Equal(t, credentials.CustodyPlatform, v.Custody, "version %d", v.Version)
	}

	// A manual read of a name never submitted waits for its submission,
	// so it fails only when the context ends.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = svc.ReadCredential(short, "missing", 0)
	require.Error(t, err)
}

// captureAudit records every event emitted to it.
type captureAudit struct {
	mu     sync.Mutex
	events []audit.AuditEvent
}

func (c *captureAudit) Emit(_ context.Context, ev audit.AuditEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *captureAudit) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return &audit.Page{}, nil
}

func (c *captureAudit) Close() error { return nil }

func TestCustody_InAuditRecord(t *testing.T) {
	ctx := context.Background()
	deployment, _ := newFakeDeployment(t)
	al := &captureAudit{}
	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy:       credentials.StrategyBarrier,
		Backend:        fakeRemoteName,
		BackendOptions: map[string]string{"deployment": deployment},
	}, newMemoryStore(t), slog.New(slog.DiscardHandler), credentials.WithAuditLogger(al))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v1")))
	_, err = svc.RotateCredential(ctx, "k", credentials.RotateOptions{NewValue: []byte("v2")})
	require.NoError(t, err)

	al.mu.Lock()
	defer al.mu.Unlock()
	require.NotEmpty(t, al.events)
	for _, ev := range al.events {
		assert.Equal(t, string(credentials.CustodyProviderEnvelope), ev.Attributes["custody"], "%s", ev.Action)
		assert.Equal(t, fakeRemoteName, ev.Attributes["backend"], "%s", ev.Action)
	}
}

// TestForTenant_SharesBackend: a tenant's derived service opens its home
// store through the backend the node started with.
func TestForTenant_SharesBackend(t *testing.T) {
	ctx := context.Background()
	deployment, remote := newFakeDeployment(t)
	logger := slog.New(slog.DiscardHandler)
	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy:       credentials.StrategyBarrier,
		Backend:        fakeRemoteName,
		BackendOptions: map[string]string{"deployment": deployment},
	}, nil, logger)
	require.NoError(t, err)
	home := newMemoryStore(t)
	tenantSvc, err := svc.ForTenant(ctx, "tenant-a", home, newNodeBarrier(t, logger))
	require.NoError(t, err)
	assert.Equal(t, fakeRemoteDescriptor, tenantSvc.Backend())

	require.NoError(t, tenantSvc.StoreCredential(ctx, "t", []byte("v1")))
	keys, err := remote.List(ctx, "")
	require.NoError(t, err)
	assert.NotEmpty(t, keys, "the tenant's credential is kept by the backend")
}
