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

// auditBindingFakeClient is a transport.AuditClient whose verify answers
// are fixed by the test.
type auditBindingFakeClient struct {
	verify     *transport.AuditVerifyResult
	replicated *transport.ChainContinuityResult
	err        error
	gotTenant  string
}

func (f *auditBindingFakeClient) EmitAudit(context.Context, transport.AuditEvent) error {
	return nil
}

func (f *auditBindingFakeClient) QueryAudit(context.Context, transport.AuditFilter) (*transport.AuditPage, error) {
	return &transport.AuditPage{}, nil
}

func (f *auditBindingFakeClient) VerifyChain(context.Context) (*transport.AuditVerifyResult, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.verify, nil
}

func (f *auditBindingFakeClient) VerifyReplicatedChain(_ context.Context, tenantID string) (*transport.ChainContinuityResult, error) {
	f.gotTenant = tenantID
	if f.err != nil {
		return nil, f.err
	}
	return f.replicated, nil
}

// auditBindingTransport wraps an embedded transport and exposes a fixed
// audit client through transport.AuditProvider.
type auditBindingTransport struct {
	transport.Transport
	ac transport.AuditClient
}

func (t *auditBindingTransport) AuditClient() transport.AuditClient { return t.ac }

// newAuditBindingForTest wires an AuditBinding to a client whose transport
// exposes ac; a nil ac uses the bare embedded transport, which has no audit
// logger and so no audit client.
func newAuditBindingForTest(t *testing.T, ac transport.AuditClient) *AuditBinding {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	var wire transport.Transport = tr
	if ac != nil {
		wire = &auditBindingTransport{Transport: tr, ac: ac}
	}
	cl, err := sdk.NewClient(wire)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	log := testLogger(t)
	conn := &ConnectionBinding{logger: log}
	conn.client.Store(cl)
	return NewAuditBinding(log, conn)
}

func TestAuditBinding_VerifyChain_Success(t *testing.T) {
	want := &transport.AuditVerifyResult{Verified: true, Files: 2, Records: 7, Genesis: true}
	b := newAuditBindingForTest(t, &auditBindingFakeClient{verify: want})

	got, err := b.VerifyChain()
	if err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	if got != want {
		t.Fatalf("VerifyChain = %+v, want %+v", got, want)
	}
}

func TestAuditBinding_VerifyChain_TamperVerdictIsNotError(t *testing.T) {
	want := &transport.AuditVerifyResult{Verified: false, Reason: "hash mismatch at record 3"}
	b := newAuditBindingForTest(t, &auditBindingFakeClient{verify: want})

	got, err := b.VerifyChain()
	if err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	if got.Verified || got.Reason != want.Reason {
		t.Fatalf("VerifyChain = %+v, want %+v", got, want)
	}
}

func TestAuditBinding_VerifyChain_NoAuditClient(t *testing.T) {
	b := newAuditBindingForTest(t, nil)

	_, err := b.VerifyChain()
	var unavailable *AuditClientUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("VerifyChain error = %T %v, want AuditClientUnavailableError", err, err)
	}
}

func TestAuditBinding_VerifyChain_TransportError(t *testing.T) {
	boom := errors.New("rotation race")
	b := newAuditBindingForTest(t, &auditBindingFakeClient{err: boom})

	if _, err := b.VerifyChain(); !errors.Is(err, boom) {
		t.Fatalf("VerifyChain error = %v, want %v", err, boom)
	}
}

func TestAuditBinding_VerifyChain_NotConnected(t *testing.T) {
	log := testLogger(t)
	b := NewAuditBinding(log, &ConnectionBinding{logger: log})

	_, err := b.VerifyChain()
	var notConn *NotConnectedError
	if !errors.As(err, &notConn) {
		t.Fatalf("VerifyChain error = %T %v, want NotConnectedError", err, err)
	}
}

func TestAuditBinding_VerifyReplicatedChain_Success(t *testing.T) {
	want := &transport.ChainContinuityResult{Verified: true, Records: 5, Head: 9, Low: 5, Genesis: false}
	fake := &auditBindingFakeClient{replicated: want}
	b := newAuditBindingForTest(t, fake)

	got, err := b.VerifyReplicatedChain("tenant-a")
	if err != nil {
		t.Fatalf("VerifyReplicatedChain: %v", err)
	}
	if got != want {
		t.Fatalf("VerifyReplicatedChain = %+v, want %+v", got, want)
	}
	if fake.gotTenant != "tenant-a" {
		t.Fatalf("tenant passed = %q, want %q", fake.gotTenant, "tenant-a")
	}
}

func TestAuditBinding_VerifyReplicatedChain_EmptyTenantPassedThrough(t *testing.T) {
	fake := &auditBindingFakeClient{replicated: &transport.ChainContinuityResult{Verified: true}}
	b := newAuditBindingForTest(t, fake)

	if _, err := b.VerifyReplicatedChain(""); err != nil {
		t.Fatalf("VerifyReplicatedChain: %v", err)
	}
	if fake.gotTenant != "" {
		t.Fatalf("tenant passed = %q, want empty", fake.gotTenant)
	}
}

func TestAuditBinding_VerifyReplicatedChain_NoAuditClient(t *testing.T) {
	b := newAuditBindingForTest(t, nil)

	_, err := b.VerifyReplicatedChain("")
	var unavailable *AuditClientUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("VerifyReplicatedChain error = %T %v, want AuditClientUnavailableError", err, err)
	}
}

func TestAuditBinding_VerifyReplicatedChain_TransportError(t *testing.T) {
	boom := errors.New("replicated audit not entitled")
	b := newAuditBindingForTest(t, &auditBindingFakeClient{err: boom})

	if _, err := b.VerifyReplicatedChain("tenant-a"); !errors.Is(err, boom) {
		t.Fatalf("VerifyReplicatedChain error = %v, want %v", err, boom)
	}
}
