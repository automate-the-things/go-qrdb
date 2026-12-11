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

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

const delegationBindingTenant = "acme"

// newRealDelegationEnrollment is the real CertEnrollmentService over an
// in-memory CA that keeps delegation policies (as the REST handler tests
// build it).
func newRealDelegationEnrollment(t *testing.T) *service.CertEnrollmentService {
	t.Helper()
	p := cert.NewDefaultProvider(kvstoretest.NewGuardedMemoryStore(), sealtest.UnsealedBarrier(t),
		cert.WithTrustDomain("db.example.com"))
	if err := p.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize CA: %v", err)
	}
	store, ok := any(p).(cert.DelegationPolicyStore)
	if !ok {
		t.Fatalf("%T keeps no delegation policies", p)
	}
	return service.NewCertEnrollmentService(p, nil, nil, service.WithDelegationPolicyStore(store))
}

// newDelegationCertBinding is a CertBinding over the embedded transport
// whose caller is bound to callerTenant, the in-process stand-in for an
// authenticated connection of that tenant.
func newDelegationCertBinding(t *testing.T, certEnroll service.CertEnrollmentServicer, callerTenant string) *CertBinding {
	t.Helper()
	binder := func(ctx context.Context) (context.Context, error) {
		return tenant.WithTenantID(ctx, callerTenant), nil
	}
	trans, err := embedded.New(newMockKVService(), newMockAdminService(),
		embedded.WithCertEnrollment(certEnroll), embedded.WithContextBinder(binder))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(trans)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	return NewCertBinding(testLogger(t), conn)
}

func TestCertBinding_DelegationPolicies_RoundTrip(t *testing.T) {
	b := newDelegationCertBinding(t, newRealDelegationEnrollment(t), delegationBindingTenant)

	p, err := b.PutDelegationPolicy(transport.DelegationPolicyRequest{Principal: "billing", Scope: []string{"kv:get"}, TTL: "30m"})
	if err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	if p.TenantID != delegationBindingTenant || p.Principal != "billing" || p.TTL != "30m0s" {
		t.Fatalf("put = %+v", p)
	}
	list, err := b.ListDelegationPolicies()
	if err != nil {
		t.Fatalf("ListDelegationPolicies: %v", err)
	}
	if len(list) != 1 || list[0].TenantID != delegationBindingTenant || list[0].Principal != "billing" {
		t.Fatalf("list = %+v", list)
	}
	if err := b.DeleteDelegationPolicy("billing"); err != nil {
		t.Fatalf("DeleteDelegationPolicy: %v", err)
	}
	list, err = b.ListDelegationPolicies()
	if err != nil || len(list) != 0 {
		t.Fatalf("list after delete = %+v, %v", list, err)
	}
}

func TestCertBinding_ListDelegationPolicies_EmptyIsNonNil(t *testing.T) {
	b := newDelegationCertBinding(t, newRealDelegationEnrollment(t), delegationBindingTenant)
	list, err := b.ListDelegationPolicies()
	if err != nil {
		t.Fatalf("ListDelegationPolicies: %v", err)
	}
	if list == nil || len(list) != 0 {
		t.Fatalf("list = %#v, want non-nil empty", list)
	}
}

// failingPolicyEnroll is a CertEnrollmentServicer whose policy list fails.
type failingPolicyEnroll struct {
	service.CertEnrollmentServicer
}

var errPolicyStoreDown = errors.New("policy store down")

func (failingPolicyEnroll) ListDelegationPolicies(context.Context, string) ([]delegation.Policy, error) {
	return nil, errPolicyStoreDown
}

func TestCertBinding_ListDelegationPolicies_ErrorIsNotEmptyList(t *testing.T) {
	t.Run("system tenant refused", func(t *testing.T) {
		b := newDelegationCertBinding(t, newRealDelegationEnrollment(t), tenantid.System)
		list, err := b.ListDelegationPolicies()
		var denied *service.DelegationDeniedError
		if !errors.As(err, &denied) {
			t.Fatalf("err = %v, want DelegationDeniedError", err)
		}
		if list != nil {
			t.Fatalf("list = %#v, want nil on refusal", list)
		}
	})
	t.Run("service error", func(t *testing.T) {
		b := newDelegationCertBinding(t, failingPolicyEnroll{}, delegationBindingTenant)
		list, err := b.ListDelegationPolicies()
		if !errors.Is(err, errPolicyStoreDown) {
			t.Fatalf("err = %v, want %v", err, errPolicyStoreDown)
		}
		if list != nil {
			t.Fatalf("list = %#v, want nil on error", list)
		}
	})
}

func TestCertBinding_DelegationPolicies_NotConnected(t *testing.T) {
	b := NewCertBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	_, wantErr := b.conn.loadClient()
	if wantErr == nil {
		t.Fatal("loadClient on an unconnected binding returned no error")
	}
	if _, err := b.PutDelegationPolicy(transport.DelegationPolicyRequest{Principal: "billing"}); err == nil || err.Error() != wantErr.Error() {
		t.Errorf("Put err = %v, want %v", err, wantErr)
	}
	if list, err := b.ListDelegationPolicies(); err == nil || err.Error() != wantErr.Error() || list != nil {
		t.Errorf("List = %#v, %v, want nil, %v", list, err, wantErr)
	}
	if err := b.DeleteDelegationPolicy("billing"); err == nil || err.Error() != wantErr.Error() {
		t.Errorf("Delete err = %v, want %v", err, wantErr)
	}
}
