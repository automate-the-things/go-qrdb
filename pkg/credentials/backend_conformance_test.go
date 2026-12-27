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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials/credtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// fakeRemoteName is the fake remote backend these tests register: a
// provider-envelope store standing in for a cloud secret manager. It keeps
// every record in an in-memory deployment named by the "deployment"
// option, never in the local store the node binds, so every service built
// with the same deployment sees one remote store, as the nodes of one
// cluster see one cloud account.
const fakeRemoteName = "fake-remote"

var fakeRemoteDescriptor = credentials.BackendDescriptor{
	Name:     fakeRemoteName,
	Provider: "fake-cloud",
	Custody:  credentials.CustodyProviderEnvelope,
}

// fakeDeployments holds each deployment's remote store by name.
var fakeDeployments sync.Map // string -> credentials.Store

func init() {
	if err := credentials.RegisterBackend(fakeRemoteName, newFakeRemote); err != nil {
		panic(err)
	}
}

type fakeRemote struct {
	remote credentials.Store
}

func newFakeRemote(options map[string]string) (credentials.Backend, error) {
	deployment := options["deployment"]
	if deployment == "" {
		return nil, errors.New("fake-remote: no deployment option")
	}
	st, ok := fakeDeployments.Load(deployment)
	if !ok {
		return nil, errors.New("fake-remote: unknown deployment " + deployment)
	}
	return &fakeRemote{remote: st.(credentials.Store)}, nil
}

func (*fakeRemote) Descriptor() credentials.BackendDescriptor { return fakeRemoteDescriptor }

// Open keeps each tenant's records under its own namespace of the one
// deployment, as a cloud secret manager keeps them under a tenant path.
func (f *fakeRemote) Open(tenant string, _ credentials.Store) (credentials.Store, error) {
	return credentials.NamespacedStore(f.remote, tenant)
}

// newFakeDeployment creates a remote deployment named after t and returns
// its name and its store.
func newFakeDeployment(t *testing.T) (string, credentials.Store) {
	t.Helper()
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	name := t.Name()
	fakeDeployments.Store(name, st)
	t.Cleanup(func() { fakeDeployments.Delete(name) })
	return name, st
}

func newMemoryStore(t *testing.T) credentials.Store {
	t.Helper()
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	return st
}

var localDescriptor = credentials.BackendDescriptor{
	Name:     credentials.LocalBackend,
	Provider: "qrdb",
	Custody:  credentials.CustodyPlatform,
}

// TestConformance_Local runs the conformance suite on the local backend:
// two services over one store, as two nodes over one replicated KV.
func TestConformance_Local(t *testing.T) {
	credtest.Run(t, credtest.Target{
		Backend: localDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			shared := newMemoryStore(t)
			var nodes []*credentials.CredentialService
			for range 2 {
				svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier},
					shared, slog.New(slog.DiscardHandler), credentials.WithRotationValueSource(source), credentials.WithTenant(tenant))
				require.NoError(t, err)
				nodes = append(nodes, svc)
			}
			return nodes
		},
	})
}

// TestConformance_LocalReplicated runs the conformance suite on the local
// backend of a three-node Raft cluster: each node's service is bound to
// the replicated system store.
func TestConformance_LocalReplicated(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a three-node Raft cluster")
	}
	credtest.Run(t, credtest.Target{
		Backend: localDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			ctx := context.Background()
			// NewCluster forms the system shard the credential store
			// replicates through.
			raft := raftharness.NewCluster(t, 3)
			var nodes []*credentials.CredentialService
			for _, host := range raft.Hosts {
				adapter := raftbackend.New(host)
				backend := lifecycle.NewReplicatedSealBackend(
					service.NewKVService(adapter, shard.ShardKV),
					service.NewTransactionService(adapter, shard.ShardKV),
				)
				systemStore, ok := backend.(credentials.Store)
				require.True(t, ok, "the replicated seal backend is a credential store")
				svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier},
					nil, slog.New(slog.DiscardHandler), credentials.WithRotationValueSource(source), credentials.WithTenant(tenant))
				require.NoError(t, err)
				require.NoError(t, svc.BindStore(ctx, systemStore))
				nodes = append(nodes, svc)
			}
			return nodes
		},
	})
}

// TestConformance_FakeRemote runs the conformance suite on the fake remote
// backend: two services, each bound to its own local store, keep their
// records in one remote deployment.
func TestConformance_FakeRemote(t *testing.T) {
	deployment, _ := newFakeDeployment(t)
	credtest.Run(t, credtest.Target{
		Backend: fakeRemoteDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			var nodes []*credentials.CredentialService
			for range 2 {
				svc, err := credentials.NewCredentialService(&credentials.Config{
					Strategy:       credentials.StrategyBarrier,
					Backend:        fakeRemoteName,
					BackendOptions: map[string]string{"deployment": deployment},
				}, newMemoryStore(t), slog.New(slog.DiscardHandler), credentials.WithRotationValueSource(source), credentials.WithTenant(tenant))
				require.NoError(t, err)
				nodes = append(nodes, svc)
			}
			return nodes
		},
	})
}

// TestFakeRemote_ValuesStayOutOfLocal: a remote backend's values and
// records are written to the remote store only.
func TestFakeRemote_ValuesStayOutOfLocal(t *testing.T) {
	ctx := context.Background()
	deployment, remote := newFakeDeployment(t)
	local := newMemoryStore(t)
	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy:       credentials.StrategyBarrier,
		Backend:        fakeRemoteName,
		BackendOptions: map[string]string{"deployment": deployment},
	}, local, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "api-key", []byte("v1")))

	keys, err := local.List(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, keys, "the local store holds nothing of a remote backend's credential")
	keys, err = remote.List(ctx, "")
	require.NoError(t, err)
	assert.NotEmpty(t, keys, "the remote store holds the credential")
}

// TestBackend_UnregisteredNameFailsStart: a configured backend name that no
// RegisterBackend call registered fails construction with the typed error.
func TestBackend_UnregisteredNameFailsStart(t *testing.T) {
	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy: credentials.StrategyBarrier,
		Backend:  "no-such-backend",
	}, newMemoryStore(t), slog.New(slog.DiscardHandler))
	require.Nil(t, svc)
	require.ErrorIs(t, err, credentials.ErrUnknownBackend)
	var unknown *credentials.UnknownBackendError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, "no-such-backend", unknown.Name)
	assert.Contains(t, unknown.Registered, credentials.LocalBackend)
	assert.Contains(t, unknown.Registered, fakeRemoteName)
	assert.Contains(t, err.Error(), `"no-such-backend"`)
}
