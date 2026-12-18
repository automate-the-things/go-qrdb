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

package quic

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
)

// quicTenantRecoverySvc answers the tenant recovery-domain verbs on top of
// the tenant holder double, recording what reached the service.
type quicTenantRecoverySvc struct {
	quicTenantHolderSvc
}

func (m *quicTenantRecoverySvc) TenantBarrierRecoveryOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return m.TenantBarrierOfficerRegister(ctx, tenantID, req)
}

func (m *quicTenantRecoverySvc) TenantBarrierRecoveryOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	return m.TenantBarrierOfficerList(ctx, tenantID)
}

func (m *quicTenantRecoverySvc) TenantBarrierRecoveryShareClaimBegin(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error) {
	return m.TenantBarrierShareClaimBegin(ctx, tenantID, username, thumbprint)
}

func (m *quicTenantRecoverySvc) TenantBarrierRecoveryShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, thumbprint string) (*ceremony.ShareClaimResult, error) {
	return m.TenantBarrierShareClaimComplete(ctx, tenantID, username, nonceHex, signature, thumbprint)
}

func (m *quicTenantRecoverySvc) TenantBarrierRecoveryGenerate(_ context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rec.tenantID, m.rec.threshold, m.rec.policy = tenantID, threshold, policy
	if m.err != nil {
		return nil, m.err
	}
	return &seal.RecoveryKeyResult{ShareCount: 3, Threshold: threshold, TotalShares: 3}, nil
}

// TestQUICRoundTrip_TenantBarrierRecovery_Verbs drives every tenant recovery
// verb through a real QUIC server and pins what reached the service and what
// came back.
func TestQUICRoundTrip_TenantBarrierRecovery_Verbs(t *testing.T) {
	svc := &quicTenantRecoverySvc{}
	tr := startMTLSRoundTripServer(t, quicserver.WithTenantService(svc))
	ctx := context.Background()

	reg, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "rec-1"})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryOfficerRegister: %v", err)
	}
	if svc.seen().tenantID != "acme" || svc.seen().register == nil || svc.seen().register.Username != "rec-1" {
		t.Fatalf("service saw tenant %q register %+v", svc.seen().tenantID, svc.seen().register)
	}
	if string(reg.CertPEM) != "cert-pem" {
		t.Fatalf("OfficerRegisterResponse = %+v", reg)
	}

	officers, err := tr.TenantBarrierRecoveryOfficerList(ctx, "globex")
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryOfficerList: %v", err)
	}
	if svc.seen().tenantID != "globex" || len(officers) != 1 || officers[0].Username != "carol" {
		t.Fatalf("TenantBarrierRecoveryOfficerList = %+v (service saw %q)", officers, svc.seen().tenantID)
	}

	begin, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "carol"})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryShareClaimBegin: %v", err)
	}
	if svc.seen().username != "carol" || svc.seen().thumbprint == "" {
		t.Fatalf("service saw user %q thumbprint %q", svc.seen().username, svc.seen().thumbprint)
	}
	if begin.NonceHex != "cafe" || !begin.ExpiresAt.Equal(time.Unix(1700000600, 0)) {
		t.Fatalf("ShareClaimBeginResponse = %+v", begin)
	}

	done, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{
		TenantID: "acme", Username: "carol", NonceHex: "cafe", Signature: []byte("sig"),
	})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryShareClaimComplete: %v", err)
	}
	if svc.seen().nonceHex != "cafe" || !bytes.Equal(svc.seen().signature, []byte("sig")) {
		t.Fatalf("service saw nonce %q signature %q", svc.seen().nonceHex, svc.seen().signature)
	}
	if done.ShareIndex != 3 || string(done.Envelope) != `{"env":1}` {
		t.Fatalf("ShareClaimCompleteResponse = %+v", done)
	}

	keys, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryGenerate: %v", err)
	}
	if svc.seen().threshold != 2 || keys.Threshold != 2 || keys.ShareCount != 3 {
		t.Fatalf("TenantBarrierRecoveryGenerate = %+v (service saw threshold %d)", keys, svc.seen().threshold)
	}
}

// TestQUICRoundTrip_TenantBarrierRecovery_ErrorsAndRefusals pins that a
// service error comes back as a RequestError naming the verb, and that nil
// or unencodable requests are refused before the wire.
func TestQUICRoundTrip_TenantBarrierRecovery_ErrorsAndRefusals(t *testing.T) {
	svc := &quicTenantRecoverySvc{quicTenantHolderSvc{err: errors.New("registry unavailable")}}
	tr := startMTLSRoundTripServer(t, quicserver.WithTenantService(svc))
	ctx := context.Background()

	failing := map[string]func() error{
		"tenant.BarrierRecoveryOfficerRegister": func() error {
			_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"tenant.BarrierRecoveryOfficerList": func() error { _, err := tr.TenantBarrierRecoveryOfficerList(ctx, "acme"); return err },
		"tenant.BarrierRecoveryShareClaimBegin": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"tenant.BarrierRecoveryShareClaimComplete": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "carol"})
			return err
		},
		"tenant.BarrierRecoveryGenerate": func() error {
			_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
			return err
		},
	}
	for method, call := range failing {
		requireQUICRequestError(t, call(), method)
	}

	svc.mu.Lock()
	svc.rec.tenantID = ""
	svc.mu.Unlock()
	nilCalls := map[string]func() error{
		"TenantBarrierRecoveryOfficerRegister":    func() error { _, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, nil); return err },
		"TenantBarrierRecoveryShareClaimBegin":    func() error { _, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, nil); return err },
		"TenantBarrierRecoveryShareClaimComplete": func() error { _, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, nil); return err },
		"TenantBarrierRecoveryGenerate":           func() error { _, err := tr.TenantBarrierRecoveryGenerate(ctx, nil); return err },
	}
	for method, call := range nilCalls {
		requireQUICNilTenantHolderRequest(t, call(), method)
	}

	for _, threshold := range []int{0, -1} {
		_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: threshold})
		var re *transport.RequestError
		var terr *holderconv.ThresholdError
		if !errors.As(err, &re) || re.Method != "TenantBarrierRecoveryGenerate" || !errors.As(err, &terr) {
			t.Errorf("TenantBarrierRecoveryGenerate(threshold %d) = %v, want a RequestError carrying ThresholdError", threshold, err)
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
	if svc.seen().tenantID != "" {
		t.Fatalf("a refused request reached the service (tenant %q)", svc.seen().tenantID)
	}
}
