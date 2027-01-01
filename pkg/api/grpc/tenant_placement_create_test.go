// Copyright 2026 Jeremy Hahn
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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// createRecordingTenants is the tenant service onboarding creates through. A
// create or undo records the tenant, which a refused policy must never cause.
type createRecordingTenants struct {
	tenant.TenantServicer
	mu      sync.Mutex
	created []string
}

func (c *createRecordingTenants) CreateTenant(_ context.Context, id, _ string, _ tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.created = append(c.created, id)
	return nil, errCreateReached
}

func (c *createRecordingTenants) UndoCreate(_ context.Context, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.created = append(c.created, "undo:"+id)
	return nil
}

func (c *createRecordingTenants) calls() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.created...)
}

// errCreateReached is what createRecordingTenants answers a create with.
var errCreateReached = errors.New("tenant create reached")

// The identity collaborators are reached only after a tenant is created; a
// call through any of them panics on its nil interface and fails the test.
type unreachedUsers struct{ user.UserServicer }
type unreachedRoles struct{ role.RoleServicer }
type unreachedCerts struct{ cert.CertProvider }

// policyKV is an in-memory barrierinit.KV for the placement policy book.
type policyKV struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (k *policyKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return v, ok, nil
}

func (k *policyKV) PutIf(_ context.Context, key string, expected, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if string(k.m[key]) != string(expected) {
		return false, nil
	}
	k.m[key] = value
	return true, nil
}

func (k *policyKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range maps.All(k.m) {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

var _ barrierinit.KV = (*policyKV)(nil)

// TestCreateTenant_InvalidPolicyCreatesNothing drives TenantCreate over gRPC
// into the real onboarding service and placement policy service: every
// invalid policy submitted with a create is refused before the tenant, its
// identities or its policy record are written.
func TestCreateTenant_InvalidPolicyCreatesNothing(t *testing.T) {
	adminKey, csrPEM := policyAdminCSR(t)
	otherKey, _, err := certtest.NewKey()
	if err != nil {
		t.Fatalf("other key: %v", err)
	}
	issued := time.Now().Add(-time.Minute).Unix()
	selected := func(tenantID string, epoch uint64) placementpolicy.Policy {
		return placementpolicy.Policy{Tenant: tenantID, Epoch: epoch, IssuedAt: issued, Selector: map[string]string{"zone": "a"}}
	}
	sign := func(signer *ecdsa.PrivateKey, p placementpolicy.Policy) []byte {
		t.Helper()
		signed, err := placementpolicy.Sign(signer, p)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		raw, err := signed.Marshal()
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return raw
	}
	unsigned, err := selected("acme", 1).Marshal()
	if err != nil {
		t.Fatalf("marshal unsigned: %v", err)
	}

	cases := []struct {
		name   string
		policy []byte
	}{
		{"not a policy", []byte("{not json")},
		{"unsigned", unsigned},
		{"signed by a key not the first admin's", sign(otherKey, selected("acme", 1))},
		{"a later epoch than 1", sign(adminKey, selected("acme", 2))},
		{"another tenant's", sign(adminKey, selected("globex", 1))},
		{"a named set of no member", sign(adminKey, placementpolicy.Policy{Tenant: "acme", Epoch: 1, IssuedAt: issued, Nodes: []string{"no-such-node"}})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tenants := &createRecordingTenants{}
			kv := &policyKV{m: map[string][]byte{}}
			policies := placementpolicy.NewService(placementpolicy.NewBook(kv, nil),
				func(context.Context, string) (barrierinit.Anchors, error) { return barrierinit.Anchors{}, nil },
				placementpolicy.DefaultAlgorithms(),
				func(context.Context) ([]string, error) { return []string{"node-1"}, nil }, nil, nil, nil)
			onboarding := service.NewTenantOnboardingService(service.TenantOnboardingDeps{
				Tenants:           tenants,
				Users:             unreachedUsers{},
				Roles:             unreachedRoles{},
				Certs:             unreachedCerts{},
				Logger:            slog.New(slog.DiscardHandler),
				PlacementPolicies: policies,
			})
			client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
				WithTenantOnboarding(onboarding))
			defer cleanup()

			_, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
				Id: "acme", Name: "Acme", AdminUsername: "alice", AdminCsrPem: string(csrPEM),
				PlacementPolicy: tc.policy,
			})
			if err == nil {
				t.Fatal("TenantCreate with an invalid placement policy succeeded")
			}
			if code := status.Code(err); code == codes.OK || code == codes.Internal || code == codes.Unknown {
				t.Fatalf("TenantCreate refusal code = %s (%v); want a caller error", code, err)
			}
			if got := tenants.calls(); len(got) != 0 {
				t.Fatalf("a refused policy reached the tenant service: %v", got)
			}
			if records, _ := kv.Scan(context.Background(), placementpolicy.Prefix); len(records) != 0 {
				t.Fatalf("a refused policy left %d policy records", len(records))
			}
		})
	}
}

// policyAdminCSR is a first admin's key and its CSR.
func policyAdminCSR(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	keyPEM, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatalf("admin CSR: %v", err)
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		t.Fatal("admin key: no PEM block")
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("admin key: %v", err)
	}
	return key, csrPEM
}
