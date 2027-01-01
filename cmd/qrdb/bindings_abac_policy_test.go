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

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// abacPolicyBindingTransport answers the ABAC policy calls of a client over
// an embedded transport from a fake, recording what each call was sent.
type abacPolicyBindingTransport struct {
	transport.Transport
	err     error
	stored  *sdk.ABACPolicy
	list    *transport.ABACPolicyListResponse
	sent    *sdk.ABACPolicy
	req     *transport.ABACPolicyRequest
	listReq *transport.ABACPolicyListRequest
}

func (f *abacPolicyBindingTransport) CreateABACPolicy(_ context.Context, p *sdk.ABACPolicy) (*sdk.ABACPolicy, error) {
	f.sent = p
	if f.err != nil {
		return nil, f.err
	}
	return f.stored, nil
}

func (f *abacPolicyBindingTransport) GetABACPolicy(_ context.Context, req *transport.ABACPolicyRequest) (*sdk.ABACPolicy, error) {
	f.req = req
	if f.err != nil {
		return nil, f.err
	}
	return f.stored, nil
}

func (f *abacPolicyBindingTransport) ListABACPolicies(_ context.Context, req *transport.ABACPolicyListRequest) (*transport.ABACPolicyListResponse, error) {
	f.listReq = req
	if f.err != nil {
		return nil, f.err
	}
	return f.list, nil
}

func (f *abacPolicyBindingTransport) UpdateABACPolicy(_ context.Context, p *sdk.ABACPolicy) (*sdk.ABACPolicy, error) {
	f.sent = p
	if f.err != nil {
		return nil, f.err
	}
	return f.stored, nil
}

func (f *abacPolicyBindingTransport) DeleteABACPolicy(_ context.Context, req *transport.ABACPolicyRequest) error {
	f.req = req
	return f.err
}

// newABACPolicyBindingForTest returns a binding connected to a client whose
// ABAC policy calls the fake answers.
func newABACPolicyBindingForTest(t *testing.T, fake *abacPolicyBindingTransport) *ABACPolicyBinding {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	fake.Transport = tr
	cl, err := sdk.NewClient(fake)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	log := testLogger(t)
	conn := &ConnectionBinding{logger: log}
	conn.client.Store(cl)
	return NewABACPolicyBinding(log, conn)
}

func TestABACPolicyBinding_CallsTheClient(t *testing.T) {
	stored := &sdk.ABACPolicy{}
	list := &transport.ABACPolicyListResponse{Policies: []*sdk.ABACPolicy{stored}}
	fake := &abacPolicyBindingTransport{stored: stored, list: list}
	b := newABACPolicyBindingForTest(t, fake)

	in := &sdk.ABACPolicy{}
	if got, err := b.Create(in); err != nil || got != stored || fake.sent != in {
		t.Errorf("Create = %v, %v; sent %v", got, err, fake.sent)
	}

	if got, err := b.Get("t1", "p1"); err != nil || got != stored {
		t.Errorf("Get = %v, %v", got, err)
	}
	if fake.req == nil || fake.req.TenantID != "t1" || fake.req.Name != "p1" {
		t.Errorf("Get sent %+v, want tenant t1 name p1", fake.req)
	}

	if got, err := b.List("t2", 5, "tok"); err != nil || got != list {
		t.Errorf("List = %v, %v", got, err)
	}
	if fake.listReq == nil || *fake.listReq != (transport.ABACPolicyListRequest{TenantID: "t2", PageSize: 5, PageToken: "tok"}) {
		t.Errorf("List sent %+v, want tenant t2, size 5 and the token", fake.listReq)
	}

	upd := &sdk.ABACPolicy{}
	if got, err := b.Update(upd); err != nil || got != stored || fake.sent != upd {
		t.Errorf("Update = %v, %v; sent %v", got, err, fake.sent)
	}

	if err := b.Delete("t3", "p3"); err != nil {
		t.Errorf("Delete = %v", err)
	}
	if fake.req == nil || fake.req.TenantID != "t3" || fake.req.Name != "p3" {
		t.Errorf("Delete sent %+v, want tenant t3 name p3", fake.req)
	}
}

func TestABACPolicyBinding_ReturnsClientErrors(t *testing.T) {
	want := errors.New("policy refused")
	b := newABACPolicyBindingForTest(t, &abacPolicyBindingTransport{err: want})

	if got, err := b.Create(&sdk.ABACPolicy{}); got != nil || !errors.Is(err, want) {
		t.Errorf("Create = %v, %v", got, err)
	}
	if got, err := b.Get("", "p"); got != nil || !errors.Is(err, want) {
		t.Errorf("Get = %v, %v", got, err)
	}
	if got, err := b.List("", 0, ""); got != nil || !errors.Is(err, want) {
		t.Errorf("List = %v, %v", got, err)
	}
	if got, err := b.Update(&sdk.ABACPolicy{}); got != nil || !errors.Is(err, want) {
		t.Errorf("Update = %v, %v", got, err)
	}
	if err := b.Delete("", "p"); !errors.Is(err, want) {
		t.Errorf("Delete = %v", err)
	}
}

// Every ABACPolicyBinding method refuses with the not-connected error
// before any client call when the desktop has no connection.
func TestABACPolicyBinding_NotConnected(t *testing.T) {
	b := NewABACPolicyBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	_, err := b.Create(&sdk.ABACPolicy{})
	assertNotConnected(t, err)

	_, err = b.Get("", "p")
	assertNotConnected(t, err)

	_, err = b.List("", 0, "")
	assertNotConnected(t, err)

	_, err = b.Update(&sdk.ABACPolicy{})
	assertNotConnected(t, err)

	assertNotConnected(t, b.Delete("", "p"))
}
