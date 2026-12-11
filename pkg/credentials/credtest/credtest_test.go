// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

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

var localDescriptor = credentials.BackendDescriptor{
	Name:     credentials.LocalBackend,
	Provider: "qrdb",
	Custody:  credentials.CustodyPlatform,
}

// deployments holds each remote deployment's store by name.
var deployments sync.Map // string -> credentials.Store

func init() {
	if err := credentials.RegisterBackend(remoteName, newRemote); err != nil {
		panic(err)
	}
}

type remote struct {
	store credentials.Store
}

func newRemote(options map[string]string) (credentials.Backend, error) {
	deployment := options["deployment"]
	st, ok := deployments.Load(deployment)
	if !ok {
		return nil, errors.New("credtest-remote: unknown deployment " + deployment)
	}
	store, ok := st.(credentials.Store)
	if !ok {
		return nil, errors.New("credtest-remote: deployment " + deployment + " holds no store")
	}
	return &remote{store: store}, nil
}

func (*remote) Descriptor() credentials.BackendDescriptor { return remoteDescriptor }

func (r *remote) Open(credentials.Store) (credentials.Store, error) { return r.store, nil }

func newMemoryStore(t *testing.T) credentials.Store {
	t.Helper()
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("memory store: %v", err)
	}
	return st
}

// openNodes builds two barrier-strategy services with cfg, each over the
// store local returns.
func openNodes(t *testing.T, cfg credentials.Config, local func() credentials.Store, source credentials.RotationValueSource) []*credentials.CredentialService {
	t.Helper()
	var nodes []*credentials.CredentialService
	for range 2 {
		c := cfg
		svc, err := credentials.NewCredentialService(&c, local(), slog.New(slog.DiscardHandler),
			credentials.WithRotationValueSource(source))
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
		Open: func(t *testing.T, source credentials.RotationValueSource) []*credentials.CredentialService {
			shared := newMemoryStore(t)
			return openNodes(t, credentials.Config{Strategy: credentials.StrategyBarrier},
				func() credentials.Store { return shared }, source)
		},
	})
}

// TestRun_Remote runs the suite on a remote backend: two services, each
// bound to its own local store, keep their records in one remote
// deployment.
func TestRun_Remote(t *testing.T) {
	credtest.Run(t, credtest.Target{
		Backend: remoteDescriptor,
		Open: func(t *testing.T, source credentials.RotationValueSource) []*credentials.CredentialService {
			deployment := t.Name()
			deployments.Store(deployment, newMemoryStore(t))
			t.Cleanup(func() { deployments.Delete(deployment) })
			return openNodes(t, credentials.Config{
				Strategy:       credentials.StrategyBarrier,
				Backend:        remoteName,
				BackendOptions: map[string]string{"deployment": deployment},
			}, func() credentials.Store { return newMemoryStore(t) }, source)
		},
	})
}
