// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package unix

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
)

// recoveryTenantSvc answers the tenant recovery-domain verbs on top of the
// tenant holder double, recording what reached the service.
type recoveryTenantSvc struct {
	holderTenantSvc
}

func (m *recoveryTenantSvc) TenantBarrierRecoveryOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return m.TenantBarrierOfficerRegister(ctx, tenantID, req)
}

func (m *recoveryTenantSvc) TenantBarrierRecoveryOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	return m.TenantBarrierOfficerList(ctx, tenantID)
}

func (m *recoveryTenantSvc) TenantBarrierRecoveryShareClaimBegin(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error) {
	return m.TenantBarrierShareClaimBegin(ctx, tenantID, username, thumbprint)
}

func (m *recoveryTenantSvc) TenantBarrierRecoveryShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, thumbprint string) (*ceremony.ShareClaimResult, error) {
	return m.TenantBarrierShareClaimComplete(ctx, tenantID, username, nonceHex, signature, thumbprint)
}

func (m *recoveryTenantSvc) TenantBarrierRecoveryGenerate(_ context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	m.tenantID, m.threshold, m.policy = tenantID, threshold, policy
	if m.err != nil {
		return nil, m.err
	}
	return &seal.RecoveryKeyResult{ShareCount: 3, Threshold: threshold, TotalShares: 3}, nil
}

// TestUnixRT_TenantBarrierRecovery_Verbs drives every tenant recovery verb
// through a real unix-socket server and pins what reached the service and
// what came back.
func TestUnixRT_TenantBarrierRecovery_Verbs(t *testing.T) {
	svc := &recoveryTenantSvc{}
	tr, cleanup := startMTLSServer(t, unixserver.WithTenantBarrierService(svc))
	defer cleanup()
	ctx := context.Background()

	reg, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "rec-1", CSRPEM: "csr"})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryOfficerRegister: %v", err)
	}
	if svc.tenantID != "acme" || svc.register == nil || svc.register.Username != "rec-1" || reg.CertPEM != "cert-pem" {
		t.Fatalf("service saw tenant %q register %+v; got %+v", svc.tenantID, svc.register, reg)
	}

	officers, err := tr.TenantBarrierRecoveryOfficerList(ctx, "globex")
	if err != nil || svc.tenantID != "globex" || len(officers) != 1 || officers[0].Username != "carol" {
		t.Fatalf("TenantBarrierRecoveryOfficerList = %+v, %v (service saw %q)", officers, err, svc.tenantID)
	}

	begin, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "carol"})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryShareClaimBegin: %v", err)
	}
	if svc.username != "carol" || svc.thumbprint == "" || begin.NonceHex != "cafe" || !begin.ExpiresAt.Equal(time.Unix(1700000600, 0)) {
		t.Fatalf("service saw user %q thumbprint %q; got %+v", svc.username, svc.thumbprint, begin)
	}

	done, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{
		TenantID: "acme", Username: "carol", NonceHex: "cafe", Signature: []byte("sig"),
	})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryShareClaimComplete: %v", err)
	}
	if svc.nonceHex != "cafe" || !bytes.Equal(svc.signature, []byte("sig")) || done.ShareIndex != 3 || string(done.Envelope) != `{"env":1}` {
		t.Fatalf("service saw nonce %q signature %q; got %+v", svc.nonceHex, svc.signature, done)
	}

	keys, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
	if err != nil || svc.threshold != 2 || keys.Threshold != 2 || keys.ShareCount != 3 {
		t.Fatalf("TenantBarrierRecoveryGenerate = %+v, %v (service saw threshold %d)", keys, err, svc.threshold)
	}
}

// TestUnixRT_TenantBarrierRecovery_ErrorsAndRefusals pins that a service
// error comes back as a RequestError naming the verb, that nil or
// unencodable requests are refused before the wire, and that every verb
// refuses on a closed transport.
func TestUnixRT_TenantBarrierRecovery_ErrorsAndRefusals(t *testing.T) {
	svc := &recoveryTenantSvc{holderTenantSvc{err: errors.New("registry unavailable")}}
	tr, cleanup := startMTLSServer(t, unixserver.WithTenantBarrierService(svc))
	defer cleanup()
	ctx := context.Background()

	failing := map[string]func() error{
		"TenantBarrierRecoveryOfficerRegister": func() error {
			_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"TenantBarrierRecoveryOfficerList": func() error { _, err := tr.TenantBarrierRecoveryOfficerList(ctx, "acme"); return err },
		"TenantBarrierRecoveryShareClaimBegin": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"TenantBarrierRecoveryShareClaimComplete": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"TenantBarrierRecoveryGenerate": func() error {
			_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
			return err
		},
	}
	for method, call := range failing {
		requireUnixRequestError(t, call(), method)
	}

	svc.tenantID = ""
	nilCalls := map[string]func() error{
		"TenantBarrierRecoveryOfficerRegister":    func() error { _, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, nil); return err },
		"TenantBarrierRecoveryShareClaimBegin":    func() error { _, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, nil); return err },
		"TenantBarrierRecoveryShareClaimComplete": func() error { _, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, nil); return err },
		"TenantBarrierRecoveryGenerate":           func() error { _, err := tr.TenantBarrierRecoveryGenerate(ctx, nil); return err },
	}
	for method, call := range nilCalls {
		err := call()
		requireUnixRequestError(t, err, method)
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Fatalf("%s(nil): err = %v, want *NilRequestError", method, err)
		}
	}

	for _, threshold := range []int{0, -1} {
		_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: threshold})
		var terr *holderconv.ThresholdError
		requireUnixRequestError(t, err, "TenantBarrierRecoveryGenerate")
		if !errors.As(err, &terr) {
			t.Errorf("TenantBarrierRecoveryGenerate(threshold %d) = %v, want ThresholdError", threshold, err)
		}
	}

	_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{
		TenantID: "acme",
		Username: "rec-1",
		Factors:  []transport.HolderFactorEnrolment{{Name: "fido2", Params: map[string]any{"x": make(chan int)}}},
	})
	var fpErr *holderconv.FactorParamsError
	if !errors.As(err, &fpErr) || fpErr.Factor != "fido2" {
		t.Errorf("TenantBarrierRecoveryOfficerRegister(unencodable params) = %v, want a FactorParamsError for fido2", err)
	}
	if svc.tenantID != "" {
		t.Fatalf("a refused request reached the service (tenant %q)", svc.tenantID)
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, call := range failing {
		assertClosed(t, call())
	}
}
