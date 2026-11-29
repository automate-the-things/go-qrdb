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

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/pinwipe"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errPINWipeRefused is every pinWipe* double's answer: each handler then
// takes an error exit, the path a wipe is most easily forgotten on.
var errPINWipeRefused = errors.New("refused")

type pinWipeBarrierSvc struct {
	service.BarrierServicer
}

func (pinWipeBarrierSvc) BarrierInitializePrecondition(context.Context) error { return nil }

func (pinWipeBarrierSvc) BarrierInitialize(context.Context, []byte) error { return errPINWipeRefused }

func (pinWipeBarrierSvc) BarrierChangePassphrase(context.Context, []byte, []byte) error {
	return errPINWipeRefused
}

func (pinWipeBarrierSvc) BarrierSeal(context.Context) error { return errPINWipeRefused }

func (pinWipeBarrierSvc) BarrierRekeyStart(context.Context, seal.QuorumDomain, int, seal.FactorPolicy, string) (*service.QuorumRoundInfo, error) {
	return nil, errPINWipeRefused
}

func (pinWipeBarrierSvc) BarrierOfficerRevoke(context.Context, seal.QuorumDomain, string, int, string) (*service.QuorumRoundInfo, error) {
	return nil, errPINWipeRefused
}

type pinWipeCeremonySvc struct {
	service.CeremonyServicer
}

func (pinWipeCeremonySvc) CeremonyInitialize(context.Context, ceremony.CeremonyCA, *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	return nil, errPINWipeRefused
}

func (pinWipeCeremonySvc) CeremonySignCSR(context.Context, string, string, string, string) (*service.CeremonySignCSRResult, error) {
	return nil, errPINWipeRefused
}

type pinWipeOnboardingSvc struct {
	service.TenantOnboardingServicer
}

func (pinWipeOnboardingSvc) OnboardTenant(context.Context, *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	return nil, errPINWipeRefused
}

// TestRESTHandlers_WipeDecodedPINs drives every REST handler that decodes a
// PIN through its real decode and error exit, with a pinwipe.Recorder on
// the request context, and asserts each decoded PIN buffer is zero once the
// handler returns. The handlers are mode-neutral: the same code serves the
// standalone and the raft server (ruling 1350).
func TestRESTHandlers_WipeDecodedPINs(t *testing.T) {
	s := &Server{
		barrierSvc:       pinWipeBarrierSvc{},
		ceremonySvc:      pinWipeCeremonySvc{},
		tenantSvc:        &mockTenantService{},
		tenantOnboarding: pinWipeOnboardingSvc{},
	}
	cases := []struct {
		name    string
		handler http.HandlerFunc
		body    string
		want    int
	}{
		{"barrier_initialize", s.handleBarrierInitialize,
			`{"secret":"czNjcmV0","so_pin":"1111","user_pin":"2222"}`, 2},
		{"barrier_change_passphrase", s.handleBarrierChangePassphrase,
			`{"current":"YQ==","next":"Yg==","so_pin":"1111"}`, 1},
		{"barrier_seal", s.handleBarrierSeal, `{"so_pin":"1111"}`, 1},
		{"barrier_shamir_initialize", s.handleBarrierShamirInitialize,
			`{"threshold":2,"total_shares":3,"so_pin":"1111","user_pin":"2222"}`, 2},
		{"barrier_recovery_generate", s.handleBarrierRecoveryGenerate,
			`{"threshold":2,"so_pin":"1111"}`, 1},
		{"barrier_rekey_start", s.handleBarrierRekeyStart,
			`{"domain":"unseal","threshold":2,"so_pin":"1111"}`, 1},
		{"barrier_officer_revoke", s.handleBarrierOfficerRevoke,
			`{"domain":"unseal","username":"alice","so_pin":"1111"}`, 1},
		{"ceremony_initialize", s.handleCeremonyInitialize,
			`{"so_pin":"1111","user_pin":"2222"}`, 2},
		{"ceremony_sign_csr", s.handleCeremonySignCSR,
			`{"username":"so","so_pin":"1111","csr_pem":"csr","role":"node"}`, 1},
		{"tenant_create", s.handleCreateTenant,
			`{"id":"t1","name":"T1","so_pin":"1111"}`, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &pinwipe.Recorder{}
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			req = req.WithContext(pinwipe.With(req.Context(), rec))
			w := httptest.NewRecorder()
			tc.handler(w, req)
			if w.Code < 400 {
				t.Fatalf("handler succeeded against a refusing service: %d %s", w.Code, w.Body.String())
			}
			n, zero := rec.AllZero()
			if n != tc.want {
				t.Fatalf("wiped %d PIN buffers, want %d (status %d %s)", n, tc.want, w.Code, w.Body.String())
			}
			if !zero {
				t.Fatal("a decoded PIN buffer is not zero after the call")
			}
		})
	}
}
