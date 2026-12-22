// Copyright (c) 2025 Jeremy Hahn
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

// This file covers the embedded tenant registration-mode verbs and the
// tenant barrier recovery-holder verbs: each one's admission, service,
// authorization and request refusals, and the reply it builds from the
// service's answer.
package embedded

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recoveryHolderTenant is a tenant service that also serves the recovery
// holder verbs, recording the arguments each verb was called with.
type recoveryHolderTenant struct {
	mockTenantService
	err error

	tenantID   string
	username   string
	thumbprint string
	nonceHex   string
	signature  []byte
	threshold  int
	policy     seal.FactorPolicy
	registered *ceremony.RegisterOfficerRequest
}

func (r *recoveryHolderTenant) TenantBarrierRecoveryOfficerRegister(_ context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.tenantID, r.registered = tenantID, req
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.RegisterOfficerResult{Username: req.Username, CertPEM: []byte("cert"), Role: seal.HolderRole("recovery"), Designated: "pin", Factors: []string{"pin"}}, nil
}

func (r *recoveryHolderTenant) TenantBarrierRecoveryOfficerList(_ context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	r.tenantID = tenantID
	if r.err != nil {
		return nil, r.err
	}
	return []*ceremony.OfficerStatus{{Username: "alice", ShareIndex: 1}, {Username: "bob", ShareIndex: 2}}, nil
}

func (r *recoveryHolderTenant) TenantBarrierRecoveryShareClaimBegin(_ context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error) {
	r.tenantID, r.username, r.thumbprint = tenantID, username, thumbprint
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ChallengeResponse{Nonce: []byte{0xab, 0xcd}, Username: username, ExpiresAt: time.Unix(100, 0)}, nil
}

func (r *recoveryHolderTenant) TenantBarrierRecoveryShareClaimComplete(_ context.Context, tenantID, username, nonceHex string, signature []byte, thumbprint string) (*ceremony.ShareClaimResult, error) {
	r.tenantID, r.username, r.nonceHex, r.signature, r.thumbprint = tenantID, username, nonceHex, signature, thumbprint
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ShareClaimResult{ShareIndex: 3, Envelope: []byte("envelope")}, nil
}

func (r *recoveryHolderTenant) TenantBarrierRecoveryGenerate(_ context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenantID, r.threshold, r.policy = tenantID, threshold, policy
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{ShareCount: 2, Threshold: threshold, TotalShares: 2}, nil
}

// nodeDefaultRegistration is a registration service that only reports its
// node default.
type nodeDefaultRegistration struct {
	service.RegistrationServicer
	mode tenant.RegistrationMode
}

func (n nodeDefaultRegistration) NodeDefault() tenant.RegistrationMode { return n.mode }

// assertRequestError fails unless err is a *transport.RequestError for
// method.
func assertRequestError(t *testing.T, err error, method string) {
	t.Helper()
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("want *transport.RequestError, got %T: %v", err, err)
	}
	if re.Method != method {
		t.Fatalf("RequestError.Method = %q, want %q", re.Method, method)
	}
}

func assertNilService(t *testing.T, err error) {
	t.Helper()
	var ns *NilServiceError
	if !errors.As(err, &ns) {
		t.Fatalf("want *NilServiceError, got %T: %v", err, err)
	}
}

func TestSetTenantRegistration_StoresModeAndReportsEffective(t *testing.T) {
	var got tenant.TenantPatch
	svc := &mockTenantService{updateFn: func(_ context.Context, id string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
		got = patch
		return &tenant.TenantInfo{ID: id, RegistrationMode: patch.RegistrationMode}, nil
	}}
	tr := newExtTransport(t, WithTenantService(svc), WithAuthMiddleware(newGrantingAuthMW(permission.TenantsSetRegistration)))

	reg, err := tr.SetTenantRegistration(identityCtx("acme", "member"), &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"})
	if err != nil {
		t.Fatalf("SetTenantRegistration: %v", err)
	}
	if got.RegistrationMode != tenant.RegistrationModeOpen {
		t.Fatalf("patch mode = %q, want open", got.RegistrationMode)
	}
	want := transport.TenantRegistration{TenantID: "acme", Mode: "open", Effective: "open"}
	if *reg != want {
		t.Fatalf("registration = %+v, want %+v", *reg, want)
	}
}

func TestSetTenantRegistration_Refusals(t *testing.T) {
	ctx := identityCtx("acme", "member")
	req := &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "invite_only"}

	t.Run("closed", func(t *testing.T) {
		tr := closedExtTransport(t, WithTenantService(&mockTenantService{}))
		if _, err := tr.SetTenantRegistration(ctx, req); err == nil {
			t.Fatal("closed transport must refuse")
		}
	})
	t.Run("no tenant service", func(t *testing.T) {
		_, err := newExtTransport(t).SetTenantRegistration(ctx, req)
		assertNilService(t, err)
	})
	t.Run("nil request", func(t *testing.T) {
		_, err := newExtTransport(t, WithTenantService(&mockTenantService{})).SetTenantRegistration(ctx, nil)
		assertRequestError(t, err, "SetTenantRegistration")
	})
	t.Run("unknown mode", func(t *testing.T) {
		_, err := newExtTransport(t, WithTenantService(&mockTenantService{})).SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "sometimes"})
		assertRequestError(t, err, "SetTenantRegistration")
		if !errors.Is(err, tenant.ErrInvalidRegistrationMode) {
			t.Fatalf("want ErrInvalidRegistrationMode, got %v", err)
		}
	})
	t.Run("permission denied", func(t *testing.T) {
		svc := &mockTenantService{updateFn: func(context.Context, string, tenant.TenantPatch) (*tenant.TenantInfo, error) {
			t.Fatal("an unauthorized update reached the service")
			return nil, nil
		}}
		tr := newExtTransport(t, WithTenantService(svc), WithAuthMiddleware(newGrantingAuthMW()))
		if _, err := tr.SetTenantRegistration(ctx, req); err == nil {
			t.Fatal("a caller without tenants:set_registration must be refused")
		}
	})
	t.Run("service error", func(t *testing.T) {
		svc := &mockTenantService{updateFn: func(context.Context, string, tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, errSentinel
		}}
		if _, err := newExtTransport(t, WithTenantService(svc)).SetTenantRegistration(ctx, req); !errors.Is(err, errSentinel) {
			t.Fatalf("want the service error, got %v", err)
		}
	})
}

func TestGetTenantRegistration_InheritsTheNodeDefault(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
		want string
	}{
		{name: "no registration service is invite_only", want: "invite_only"},
		{name: "node default open", opts: []Option{WithRegistration(nodeDefaultRegistration{mode: tenant.RegistrationModeOpen})}, want: "open"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]Option{WithTenantService(&mockTenantService{}), WithAuthMiddleware(newGrantingAuthMW(permission.TenantsRead))}, tc.opts...)
			reg, err := newExtTransport(t, opts...).GetTenantRegistration(identityCtx("acme", "member"), "acme")
			if err != nil {
				t.Fatalf("GetTenantRegistration: %v", err)
			}
			want := transport.TenantRegistration{TenantID: "acme", Mode: "inherit", Effective: tc.want}
			if *reg != want {
				t.Fatalf("registration = %+v, want %+v", *reg, want)
			}
		})
	}
}

func TestGetTenantRegistration_Refusals(t *testing.T) {
	ctx := identityCtx("acme", "member")
	t.Run("closed", func(t *testing.T) {
		if _, err := closedExtTransport(t, WithTenantService(&mockTenantService{})).GetTenantRegistration(ctx, "acme"); err == nil {
			t.Fatal("closed transport must refuse")
		}
	})
	t.Run("no tenant service", func(t *testing.T) {
		_, err := newExtTransport(t).GetTenantRegistration(ctx, "acme")
		assertNilService(t, err)
	})
	t.Run("cross tenant", func(t *testing.T) {
		tr := newExtTransport(t, WithTenantService(&mockTenantService{}), WithAuthMiddleware(newGrantingAuthMW(permission.TenantsRead)))
		if _, err := tr.GetTenantRegistration(ctx, "globex"); err == nil {
			t.Fatal("acme must not read globex's registration")
		}
	})
	t.Run("service error", func(t *testing.T) {
		svc := &mockTenantService{getFn: func(context.Context, string) (*tenant.TenantInfo, error) { return nil, errSentinel }}
		if _, err := newExtTransport(t, WithTenantService(svc)).GetTenantRegistration(ctx, "acme"); !errors.Is(err, errSentinel) {
			t.Fatalf("want the service error, got %v", err)
		}
	})
}

func TestTenantRecoveryHolders_ReachTheService(t *testing.T) {
	ctx := identityCtx("acme", "member")
	svc := &recoveryHolderTenant{}
	tr := newExtTransport(t, WithTenantService(svc), WithAuthMiddleware(newGrantingAuthMW(
		permission.TenantBarrierOfficerRegister, permission.TenantBarrierOfficerList, permission.TenantBarrierRekey, permission.IdentityGated)))

	reg, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "alice", CSRPEM: "csr"})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if svc.tenantID != "acme" || svc.registered == nil || svc.registered.Username != "alice" {
		t.Fatalf("service saw tenant %q request %+v", svc.tenantID, svc.registered)
	}
	if reg.CertPEM != "cert" || reg.Designated != "pin" || len(reg.Factors) != 1 {
		t.Fatalf("register reply = %+v", reg)
	}

	officers, err := tr.TenantBarrierRecoveryOfficerList(ctx, "acme")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(officers) != 2 || officers[0].Username != "alice" || officers[1].ShareIndex != 2 {
		t.Fatalf("officers = %+v", officers)
	}

	begin, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "alice"})
	if err != nil {
		t.Fatalf("ClaimBegin: %v", err)
	}
	if begin.NonceHex != "abcd" || !begin.ExpiresAt.Equal(time.Unix(100, 0)) || svc.username != "alice" {
		t.Fatalf("claim begin reply = %+v (service saw %q)", begin, svc.username)
	}

	done, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "alice", NonceHex: "abcd", Signature: []byte("sig")})
	if err != nil {
		t.Fatalf("ClaimComplete: %v", err)
	}
	if done.ShareIndex != 3 || string(done.Envelope) != "envelope" || svc.nonceHex != "abcd" || string(svc.signature) != "sig" {
		t.Fatalf("claim complete reply = %+v (service saw nonce %q sig %q)", done, svc.nonceHex, svc.signature)
	}

	keys, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2, Policy: "any"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if svc.threshold != 2 || svc.policy != seal.FactorPolicy("any") || keys == nil {
		t.Fatalf("generate: service saw threshold %d policy %q, reply %+v", svc.threshold, svc.policy, keys)
	}
}

// recoveryHolderCalls runs each recovery-holder verb against tr with a
// well-formed request for tenantID and returns its error.
func recoveryHolderCalls(tenantID string) map[string]func(context.Context, *Transport) error {
	return map[string]func(context.Context, *Transport) error{
		"register": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: tenantID, Username: "alice", CSRPEM: "csr"})
			return err
		},
		"list": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierRecoveryOfficerList(ctx, tenantID)
			return err
		},
		"claim begin": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: tenantID, Username: "alice"})
			return err
		},
		"claim complete": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: tenantID, Username: "alice", NonceHex: "abcd"})
			return err
		},
		"generate": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: tenantID, Threshold: 2})
			return err
		},
	}
}

func TestTenantRecoveryHolders_Refusals(t *testing.T) {
	ctx := identityCtx("acme", "member")
	for name, call := range recoveryHolderCalls("acme") {
		t.Run(name, func(t *testing.T) {
			t.Run("closed before admission", func(t *testing.T) {
				svc := &recoveryHolderTenant{}
				if err := call(ctx, closedExtTransport(t, WithTenantService(svc))); err == nil {
					t.Fatal("closed transport must refuse")
				}
				if svc.tenantID != "" || svc.username != "" {
					t.Fatal("a closed transport reached the service")
				}
			})
			t.Run("no tenant service", func(t *testing.T) {
				assertNilService(t, call(ctx, newExtTransport(t)))
			})
			t.Run("barrier not enabled", func(t *testing.T) {
				if err := call(ctx, newExtTransport(t, WithTenantService(&mockTenantService{}))); !errors.Is(err, tenant.ErrBarrierNotEnabled) {
					t.Fatalf("a tenant service without recovery holders: want ErrBarrierNotEnabled, got %v", err)
				}
			})
			t.Run("service error", func(t *testing.T) {
				if err := call(ctx, newExtTransport(t, WithTenantService(&recoveryHolderTenant{err: errSentinel}))); !errors.Is(err, errSentinel) {
					t.Fatalf("want the service error, got %v", err)
				}
			})
			t.Run("unauthorized", func(t *testing.T) {
				svc := &recoveryHolderTenant{}
				tr := newExtTransport(t, WithTenantService(svc), WithAuthMiddleware(newGrantingAuthMW()))
				if err := call(context.Background(), tr); err == nil {
					t.Fatal("an anonymous caller without any grant must be refused")
				}
				if svc.tenantID != "" {
					t.Fatalf("an unauthorized call reached the service for %q", svc.tenantID)
				}
			})
		})
	}
}

func TestTenantRecoveryHolders_NilRequests(t *testing.T) {
	ctx := identityCtx("acme", "member")
	tr := newExtTransport(t, WithTenantService(&recoveryHolderTenant{}))
	_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, nil)
	assertRequestError(t, err, "TenantBarrierRecoveryOfficerRegister")
	_, err = tr.TenantBarrierRecoveryShareClaimBegin(ctx, nil)
	assertRequestError(t, err, "TenantBarrierRecoveryShareClaimBegin")
	_, err = tr.TenantBarrierRecoveryShareClaimComplete(ctx, nil)
	assertRequestError(t, err, "TenantBarrierRecoveryShareClaimComplete")
	_, err = tr.TenantBarrierRecoveryGenerate(ctx, nil)
	assertRequestError(t, err, "TenantBarrierRecoveryGenerate")
}

func TestTenantBarrierRecoveryGenerate_RefusesNonPositiveThreshold(t *testing.T) {
	svc := &recoveryHolderTenant{}
	tr := newExtTransport(t, WithTenantService(svc))
	for _, threshold := range []int{0, -1} {
		_, err := tr.TenantBarrierRecoveryGenerate(identityCtx("acme", "member"), &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: threshold})
		assertRequestError(t, err, "TenantBarrierRecoveryGenerate")
	}
	if svc.tenantID != "" {
		t.Fatal("a refused threshold reached the service")
	}
}

// TestTenantBarrierShareClaims_Refusals: the unseal-domain claim handshake
// refuses on a closed transport, refuses a caller with no identity when
// authorization is installed, and throttles an anonymous caller, each
// before the tenant service is asked.
func TestTenantBarrierShareClaims_Refusals(t *testing.T) {
	begin := &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "alice"}
	complete := &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "alice", NonceHex: "abcd"}
	calls := map[string]func(context.Context, *Transport) error{
		"TenantBarrierShareClaimBegin": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierShareClaimBegin(ctx, begin)
			return err
		},
		"TenantBarrierShareClaimComplete": func(ctx context.Context, tr *Transport) error {
			_, err := tr.TenantBarrierShareClaimComplete(ctx, complete)
			return err
		},
	}
	deny := func(string, bool) (bool, time.Duration) { return false, time.Second }
	for method, call := range calls {
		t.Run(method, func(t *testing.T) {
			if err := call(identityCtx("acme", "member"), closedExtTransport(t, WithTenantService(&mockTenantService{}))); err == nil {
				t.Fatal("closed transport must refuse")
			}
			if err := call(context.Background(), newExtTransport(t, WithTenantService(&mockTenantService{}), WithAuthMiddleware(newGrantingAuthMW()))); err == nil {
				t.Fatal("a caller with no identity must be refused")
			}
			err := call(context.Background(), newExtTransport(t, WithTenantService(&mockTenantService{}), WithHolderActLimiter(deny)))
			var rl *HolderActRateLimitedError
			if !errors.As(err, &rl) || rl.Operation != method {
				t.Fatalf("want a HolderActRateLimitedError for %s, got %v", method, err)
			}
		})
	}
}

func TestTenantRecoveryShareClaims_AnonymousClaimsAreThrottled(t *testing.T) {
	var keys []string
	deny := func(key string, anonymous bool) (bool, time.Duration) {
		keys = append(keys, key)
		return false, time.Second
	}
	svc := &recoveryHolderTenant{}
	tr := newExtTransport(t, WithTenantService(svc), WithHolderActLimiter(deny))

	_, err := tr.TenantBarrierRecoveryShareClaimBegin(context.Background(), &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "alice"})
	var rl *HolderActRateLimitedError
	if !errors.As(err, &rl) || rl.Operation != "TenantBarrierRecoveryShareClaimBegin" {
		t.Fatalf("want a HolderActRateLimitedError for claim begin, got %v", err)
	}
	_, err = tr.TenantBarrierRecoveryShareClaimComplete(context.Background(), &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "alice"})
	if !errors.As(err, &rl) || rl.Operation != "TenantBarrierRecoveryShareClaimComplete" {
		t.Fatalf("want a HolderActRateLimitedError for claim complete, got %v", err)
	}
	if len(keys) != 2 || keys[0] != keys[1] || keys[0] != holderActKeyPrefix+tenantScopeKey("acme") {
		t.Fatalf("throttle keys = %q", keys)
	}
	if svc.username != "" {
		t.Fatal("a throttled claim reached the service")
	}
}
