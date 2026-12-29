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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// clusterKVStore and clusterSealStore are tenant stores that name their
// cluster's trust domain, as the stores a node builds do.
type clusterKVStore struct {
	*memKVStore
	trustDomain string
}

func (s clusterKVStore) ClusterTrustDomain() string { return s.trustDomain }

type clusterSealStore struct {
	*seal.MemoryBackend
	trustDomain string
}

func (s clusterSealStore) ClusterTrustDomain() string { return s.trustDomain }

// createTrustDomainCase is one tenant service over a store whose keys the
// test can list.
type createTrustDomainCase struct {
	name string
	svc  TenantServicer
	keys func(t *testing.T) []string
}

// createTrustDomainCases builds both tenant services over empty stores that
// name trustDomain as their cluster's.
func createTrustDomainCases(t *testing.T, trustDomain string) []createTrustDomainCase {
	t.Helper()
	list := func(store interface {
		List(ctx context.Context, prefix string) ([]string, error)
	}) func(t *testing.T) []string {
		return func(t *testing.T) []string {
			t.Helper()
			keys, err := store.List(context.Background(), "")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			return keys
		}
	}
	sealStore := clusterSealStore{MemoryBackend: seal.NewMemoryBackend(), trustDomain: trustDomain}
	sealSvc, _ := newTestServiceWithStore(t, sealStore)
	kvStore := clusterKVStore{memKVStore: newMemKVStore(), trustDomain: trustDomain}
	kvSvc, err := NewKVTenantService(kvStore, testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	return []createTrustDomainCase{
		{name: "TenantService", svc: sealSvc, keys: list(sealStore)},
		{name: "kvTenantService", svc: kvSvc, keys: list(kvStore)},
	}
}

func TestCreateTenant_RefusesAnIDThatIsNoTrustDomain(t *testing.T) {
	for _, tc := range createTrustDomainCases(t, testClusterTrustDomain) {
		t.Run(tc.name, func(t *testing.T) {
			for _, id := range []string{"Acme", "acme corp", "acme!"} {
				_, err := tc.svc.CreateTenant(context.Background(), id, "Acme", IsolationPrefix, testFirstAdmin())
				var tdErr *TenantTrustDomainError
				if !errors.As(err, &tdErr) || tdErr.TenantID != id {
					t.Errorf("CreateTenant(%q) = %v, want *TenantTrustDomainError naming it", id, err)
				}
				if !errors.Is(err, spiffe.ErrTrustDomainInvalid) {
					t.Errorf("CreateTenant(%q) = %v, want it to wrap spiffe.ErrTrustDomainInvalid", id, err)
				}
			}
			if keys := tc.keys(t); len(keys) != 0 {
				t.Errorf("store holds %v after refused creates, want nothing", keys)
			}
		})
	}
}

func TestCreateTenant_RefusesTheClusterTrustDomain(t *testing.T) {
	for _, tc := range createTrustDomainCases(t, testClusterTrustDomain) {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.svc.CreateTenant(context.Background(), testClusterTrustDomain, "Cluster", IsolationPrefix, testFirstAdmin())
			var tdErr *TenantTrustDomainError
			if !errors.As(err, &tdErr) || !errors.Is(err, ErrTenantIDIsClusterTrustDomain) {
				t.Errorf("CreateTenant = %v, want *TenantTrustDomainError wrapping ErrTenantIDIsClusterTrustDomain", err)
			}
			if keys := tc.keys(t); len(keys) != 0 {
				t.Errorf("store holds %v after a refused create, want nothing", keys)
			}
		})
	}
}

// The reserved set and the shape check keep their own errors, though several
// of the IDs they refuse are no trust-domain name either.
func TestCreateTenant_TrustDomainCheckKeepsEarlierRefusals(t *testing.T) {
	for _, tc := range createTrustDomainCases(t, legacyDefaultTenantID) {
		t.Run(tc.name, func(t *testing.T) {
			for _, id := range []string{tenantid.System, legacyDefaultTenantID, "_Acme", "Acme:prod"} {
				_, err := tc.svc.CreateTenant(context.Background(), id, "Acme", IsolationPrefix, testFirstAdmin())
				var reserved *ReservedTenantIDError
				if !errors.As(err, &reserved) {
					t.Errorf("CreateTenant(%q) = %v, want *ReservedTenantIDError", id, err)
				}
			}
			_, err := tc.svc.CreateTenant(context.Background(), "Acme/prod", "Acme", IsolationPrefix, testFirstAdmin())
			var char *InvalidTenantIDCharError
			if !errors.As(err, &char) {
				t.Errorf("CreateTenant(Acme/prod) = %v, want *InvalidTenantIDCharError", err)
			}
		})
	}
}

// First boot creates the system tenant whatever the cluster trust domain is.
func TestCreateTenant_InternalCallCreatesTheSystemTenant(t *testing.T) {
	for _, trustDomain := range []string{testClusterTrustDomain, tenantid.System} {
		for _, tc := range createTrustDomainCases(t, trustDomain) {
			t.Run(tc.name+"/"+trustDomain, func(t *testing.T) {
				ctx := WithInternalCall(context.Background())
				if _, err := tc.svc.CreateTenant(ctx, tenantid.System, "System", IsolationPrefix); err != nil {
					t.Fatalf("CreateTenant(system) = %v, want it created", err)
				}
			})
		}
	}
}
