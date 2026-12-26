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

package credtest_test

import (
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials/credtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// remoteName is the remote backend this package's tests register: a
// provider-envelope store standing in for a cloud secret manager. It keeps
// every record in the in-memory deployment its "deployment" option names,
// never in the local store the service binds, so every service opened on one
// deployment sees one remote store, as the nodes of one cluster see one
// cloud account.
const remoteName = "credtest-remote"

var remoteDescriptor = credentials.BackendDescriptor{
	Name:     remoteName,
	Provider: "credtest-cloud",
	Custody:  credentials.CustodyProviderEnvelope,
}

// plaintextName is a second remote backend, of provider-plaintext custody:
// the provider holds the plaintext, as a secret manager without envelope
// encryption does. The service refuses it release-on-evidence policies, as
// it refuses the provider-envelope remote: only platform custody keeps one.
const plaintextName = "credtest-remote-plaintext"

var plaintextDescriptor = credentials.BackendDescriptor{
	Name:     plaintextName,
	Provider: "credtest-cloud",
	Custody:  credentials.CustodyProviderPlaintext,
}

// sharedName is a broken remote backend: its Open ignores the tenant and
// hands every tenant the whole deployment, so tenants see each other's
// records.
const sharedName = "credtest-remote-shared"

var sharedDescriptor = credentials.BackendDescriptor{
	Name:     sharedName,
	Provider: "credtest-cloud",
	Custody:  credentials.CustodyProviderEnvelope,
}

var localDescriptor = credentials.BackendDescriptor{
	Name:     credentials.LocalBackend,
	Provider: "qrdb",
	Custody:  credentials.CustodyPlatform,
}

// deployments holds each remote deployment's store by name.
var deployments sync.Map // string -> credentials.Store

func init() {
	for _, desc := range []credentials.BackendDescriptor{remoteDescriptor, plaintextDescriptor, sharedDescriptor} {
		err := credentials.RegisterBackend(desc.Name, func(options map[string]string) (credentials.Backend, error) {
			return newRemote(desc, options)
		})
		if err != nil {
			panic(err)
		}
	}
}

type remote struct {
	desc   credentials.BackendDescriptor
	store  credentials.Store
	shared bool
}

func newRemote(desc credentials.BackendDescriptor, options map[string]string) (credentials.Backend, error) {
	deployment := options["deployment"]
	st, ok := deployments.Load(deployment)
	if !ok {
		return nil, errors.New(desc.Name + ": unknown deployment " + deployment)
	}
	store, ok := st.(credentials.Store)
	if !ok {
		return nil, errors.New(desc.Name + ": deployment " + deployment + " holds no store")
	}
	return &remote{desc: desc, store: store, shared: desc == sharedDescriptor}, nil
}

func (r *remote) Descriptor() credentials.BackendDescriptor { return r.desc }

// Open keeps each tenant's records under its own namespace of the one
// deployment; a shared remote hands every tenant the whole deployment.
func (r *remote) Open(tenant string, _ credentials.Store) (credentials.Store, error) {
	if r.shared {
		return r.store, nil
	}
	return credentials.NamespacedStore(r.store, tenant)
}

func newMemoryStore(t *testing.T) credentials.Store {
	t.Helper()
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("memory store: %v", err)
	}
	return st
}

// openNodes builds two barrier-strategy services of tenant with cfg, each
// over the store local returns.
func openNodes(t *testing.T, tenant string, cfg credentials.Config, local func() credentials.Store, source credentials.RotationValueSource) []*credentials.CredentialService {
	t.Helper()
	var nodes []*credentials.CredentialService
	for range 2 {
		c := cfg
		svc, err := credentials.NewCredentialService(&c, local(), slog.New(slog.DiscardHandler),
			credentials.WithRotationValueSource(source), credentials.WithTenant(tenant))
		if err != nil {
			t.Fatalf("new credential service: %v", err)
		}
		nodes = append(nodes, svc)
	}
	return nodes
}

// TestRun_Local runs the suite on the built-in local backend: two services
// over one store, as two nodes over one replicated KV.
func TestRun_Local(t *testing.T) {
	credtest.Run(t, credtest.Target{
		Backend: localDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			shared := newMemoryStore(t)
			return openNodes(t, tenant, credentials.Config{Strategy: credentials.StrategyBarrier},
				func() credentials.Store { return shared }, source)
		},
	})
}

// remoteTarget is a target on the remote backend desc names: the services
// of every tenant, each bound to its own local store, keep their records in
// one remote deployment.
func remoteTarget(desc credentials.BackendDescriptor) credtest.Target {
	return credtest.Target{
		Backend: desc,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			deployment := t.Name()
			if _, loaded := deployments.LoadOrStore(deployment, newMemoryStore(t)); !loaded {
				t.Cleanup(func() { deployments.Delete(deployment) })
			}
			return openNodes(t, tenant, credentials.Config{
				Strategy:       credentials.StrategyBarrier,
				Backend:        desc.Name,
				BackendOptions: map[string]string{"deployment": deployment},
			}, func() credentials.Store { return newMemoryStore(t) }, source)
		},
	}
}

// TestRun_Remote runs the suite on a provider-envelope remote backend.
func TestRun_Remote(t *testing.T) {
	credtest.Run(t, remoteTarget(remoteDescriptor))
}

// TestRun_RemotePlaintext runs the suite on a provider-plaintext remote
// backend, which must refuse release-on-evidence policies.
func TestRun_RemotePlaintext(t *testing.T) {
	credtest.Run(t, remoteTarget(plaintextDescriptor))
}
