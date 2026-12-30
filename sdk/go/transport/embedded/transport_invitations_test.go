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

package embedded

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// fakeInvitations is a faithful service.InvitationServicer double.
type fakeInvitations struct {
	inviteFn func(context.Context, *service.InviteUserRequest) (*service.Invitation, error)
	redeemFn func(context.Context, *service.RedeemInvitationRequest) (*service.EnrolledCertificate, error)

	prepareFactorFn func(context.Context, *service.PrepareInvitationFactorRequest) (*service.InvitationFactorSubject, error)
	redeemFactorFn  func(context.Context, *service.RedeemInvitationFactorRequest) (*service.RedeemedInvitationFactor, error)
}

var (
	_ service.InvitationServicer       = (*fakeInvitations)(nil)
	_ service.InvitationFactorRedeemer = (*fakeInvitations)(nil)
)

func (f *fakeInvitations) InviteUser(ctx context.Context, req *service.InviteUserRequest) (*service.Invitation, error) {
	return f.inviteFn(ctx, req)
}

func (f *fakeInvitations) RedeemInvitation(ctx context.Context, req *service.RedeemInvitationRequest) (*service.EnrolledCertificate, error) {
	return f.redeemFn(ctx, req)
}

func (f *fakeInvitations) PrepareInvitationFactor(ctx context.Context, req *service.PrepareInvitationFactorRequest) (*service.InvitationFactorSubject, error) {
	return f.prepareFactorFn(ctx, req)
}

func (f *fakeInvitations) RedeemInvitationWithFactor(ctx context.Context, req *service.RedeemInvitationFactorRequest) (*service.RedeemedInvitationFactor, error) {
	return f.redeemFactorFn(ctx, req)
}

func TestInviteUser_InvitesIntoTheCallersTenant(t *testing.T) {
	expires := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	var got *service.InviteUserRequest
	tr := newAuthTransport(t, WithInvitations(&fakeInvitations{
		inviteFn: func(_ context.Context, req *service.InviteUserRequest) (*service.Invitation, error) {
			got = req
			return &service.Invitation{ID: 3, Token: "tok", ExpiresAt: expires, UserID: 9, Username: req.Username, TenantID: req.TenantID, Created: true}, nil
		},
	}))
	inv, err := tr.InviteUser(callerCtx("acme"), &transport.InviteUserRequest{Username: "bob", Email: "bob@example.com", Name: "Bob"})
	if err != nil {
		t.Fatalf("InviteUser: %v", err)
	}
	if got.TenantID != "acme" || got.Username != "bob" || got.Email != "bob@example.com" || got.Name != "Bob" {
		t.Fatalf("service request = %+v", got)
	}
	if inv.Token != "tok" || inv.ID != 3 || inv.UserID != 9 || !inv.Created || !inv.ExpiresAt.Equal(expires) || inv.TenantID != "acme" {
		t.Fatalf("invitation = %+v", inv)
	}
}

func TestInviteUser_Refusals(t *testing.T) {
	_, err := newAuthTransport(t).InviteUser(callerCtx("acme"), &transport.InviteUserRequest{Username: "bob"})
	assertNotImplementedError(t, err, "InviteUser")

	boom := errors.New("refused")
	tr := newAuthTransport(t, WithInvitations(&fakeInvitations{
		inviteFn: func(context.Context, *service.InviteUserRequest) (*service.Invitation, error) { return nil, boom },
	}))
	if _, err := tr.InviteUser(callerCtx("acme"), &transport.InviteUserRequest{Username: "bob"}); !errors.Is(err, boom) {
		t.Fatalf("service failure: %v", err)
	}
}

// TestInviteUser_PermissionDenied pins the authorizeTenant branch: a caller
// whose role grants nothing is refused before the invitation service is
// ever reached, exactly like every other tenant-scoped write.
func TestInviteUser_PermissionDenied(t *testing.T) {
	reached := false
	tr, err := New(newMockKVService(), &mockAdminService{},
		WithInvitations(&fakeInvitations{
			inviteFn: func(context.Context, *service.InviteUserRequest) (*service.Invitation, error) {
				reached = true
				return nil, nil
			},
		}),
		WithAuthMiddleware(newGrantingAuthMW()),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = tr.InviteUser(callerCtx("acme"), &transport.InviteUserRequest{Username: "bob"})
	if err == nil {
		t.Fatal("want denied, got nil")
	}
	if !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("err = %v, want an authorization denial", err)
	}
	if reached {
		t.Error("invitation service was reached despite a denial")
	}
}

func TestRedeemInvitation_PassesTheRequestThrough(t *testing.T) {
	var got *service.RedeemInvitationRequest
	tr := newAuthTransport(t, WithInvitations(&fakeInvitations{
		redeemFn: func(_ context.Context, req *service.RedeemInvitationRequest) (*service.EnrolledCertificate, error) {
			got = req
			return &service.EnrolledCertificate{UserID: 9, Username: "bob", TenantID: req.TenantID, CertPEM: []byte("pem"), Serial: "s"}, nil
		},
	}))
	out, err := tr.RedeemInvitation(context.Background(), &transport.RedeemInvitationRequest{TenantID: "acme", Token: "tok", CSRPEM: "csr", CertPEM: "c", ChainPEM: "ch"})
	if err != nil {
		t.Fatalf("RedeemInvitation: %v", err)
	}
	if got.TenantID != "acme" || got.Token != "tok" || string(got.CSRPEM) != "csr" || string(got.CertPEM) != "c" || string(got.ChainPEM) != "ch" {
		t.Fatalf("service request = %+v", got)
	}
	if out.Username != "bob" || out.CertPEM != "pem" || out.Serial != "s" {
		t.Fatalf("enrolled = %+v", out)
	}
}

func TestRedeemInvitation_Refusals(t *testing.T) {
	_, err := newAuthTransport(t).RedeemInvitation(context.Background(), &transport.RedeemInvitationRequest{})
	assertNotImplementedError(t, err, "RedeemInvitation")

	invalid := &service.InvitationInvalidError{}
	tr := newAuthTransport(t, WithInvitations(&fakeInvitations{
		redeemFn: func(context.Context, *service.RedeemInvitationRequest) (*service.EnrolledCertificate, error) {
			return nil, invalid
		},
	}))
	if _, err := tr.RedeemInvitation(context.Background(), &transport.RedeemInvitationRequest{}); !errors.Is(err, invalid) {
		t.Fatalf("service failure: %v", err)
	}
}

// recordingEnroller is a fido2 FactorEnroller that issues one fixed challenge
// and keeps what it was asked to verify.
type recordingEnroller struct {
	challenge []byte
	metadata  map[string]string
	expiresAt time.Time
	beginErr  error

	begun    []transport.EnrollSubject
	verified []transport.EnrollSubject
	proofs   []transport.EnrollmentProof
}

func (e *recordingEnroller) Type() transport.FactorType { return transport.FactorTypeFIDO2 }

func (e *recordingEnroller) BeginEnrollment(_ context.Context, subject transport.EnrollSubject) ([]byte, map[string]string, time.Time, error) {
	e.begun = append(e.begun, subject)
	return e.challenge, e.metadata, e.expiresAt, e.beginErr
}

func (e *recordingEnroller) VerifyEnrollment(_ context.Context, subject transport.EnrollSubject, proof transport.EnrollmentProof) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
	e.verified = append(e.verified, subject)
	e.proofs = append(e.proofs, proof)
	return &auth.AuthFactor{Type: auth.AuthFactorFIDO2, Credential: []byte("aa")}, auth.VerifiedAttestation{Level: auth.AttestationLevelHardware, AAGUID: "aaguid"}, nil
}

// factorRedemption is a transport over a servicer that admits every token for
// subject, and what the servicer saw.
type factorRedemption struct {
	tr       *Transport
	enroller *recordingEnroller
	subject  service.InvitationFactorSubject
	steps    []string
	prepared *service.PrepareInvitationFactorRequest
	redeemed *service.RedeemInvitationFactorRequest
	factor   *auth.AuthFactor
	attested auth.VerifiedAttestation
}

func newFactorRedemption(t *testing.T, opts ...Option) *factorRedemption {
	t.Helper()
	r := &factorRedemption{
		enroller: &recordingEnroller{challenge: []byte("challenge"), metadata: map[string]string{"ceremony": "c1"}},
		subject:  service.InvitationFactorSubject{InvitationID: "inv-1", UserID: 9, Username: "bob"},
	}
	r.tr = newAuthTransport(t, append([]Option{
		WithFactorEnroller(r.enroller),
		WithInvitations(&fakeInvitations{
			prepareFactorFn: func(_ context.Context, req *service.PrepareInvitationFactorRequest) (*service.InvitationFactorSubject, error) {
				r.steps = append(r.steps, "prepare")
				r.prepared = req
				if len(r.enroller.begun) != 0 {
					r.steps = append(r.steps, "enroller called first")
				}
				subject := r.subject
				return &subject, nil
			},
			redeemFactorFn: func(ctx context.Context, req *service.RedeemInvitationFactorRequest) (*service.RedeemedInvitationFactor, error) {
				r.steps = append(r.steps, "redeem")
				r.redeemed = req
				factor, attested, err := req.Enrol(ctx, r.subject)
				if err != nil {
					return nil, err
				}
				r.factor, r.attested = factor, attested
				return &service.RedeemedInvitationFactor{Factor: factor, FactorSetVersion: 4}, nil
			},
		}),
	}, opts...)...)
	return r
}

func (r *factorRedemption) begin(t *testing.T) *transport.EnrollmentChallenge {
	t.Helper()
	challenge, err := r.tr.BeginRedeemInvitationWithFactor(context.Background(), &transport.BeginRedeemInvitationFactorRequest{TenantID: "acme", Token: "tok", Type: transport.FactorTypeFIDO2})
	if err != nil {
		t.Fatalf("BeginRedeemInvitationWithFactor: %v", err)
	}
	return challenge
}

func (r *factorRedemption) answer(tenantID, sessionID string, metadata map[string]string) (*transport.AuthFactorAddResponse, error) {
	return r.tr.RedeemInvitationWithFactor(context.Background(), &transport.RedeemInvitationFactorRequest{
		TenantID: tenantID,
		Token:    "tok",
		Factor:   transport.EnrollmentResponse{SessionID: sessionID, Response: []byte("answer"), MethodMetadata: metadata},
	})
}

func TestBeginRedeemInvitationWithFactor_StoresTheChallenge(t *testing.T) {
	r := newFactorRedemption(t)
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	r.tr.nowFunc = func() time.Time { return now }

	challenge := r.begin(t)
	if len(r.steps) != 1 || r.steps[0] != "prepare" {
		t.Fatalf("steps = %v; want the servicer before the enroller", r.steps)
	}
	if r.prepared.TenantID != "acme" || r.prepared.Token != "tok" || r.prepared.Type != auth.AuthFactorFIDO2 {
		t.Fatalf("service request = %+v", r.prepared)
	}
	if want := (transport.EnrollSubject{TenantID: "acme", UserID: 9, Username: "bob"}); len(r.enroller.begun) != 1 || r.enroller.begun[0] != want {
		t.Fatalf("enroller subjects = %+v; want one %+v", r.enroller.begun, want)
	}
	if challenge.SessionID == "" || string(challenge.Challenge) != "challenge" || !maps.Equal(challenge.ChallengeMetadata, map[string]string{"ceremony": "c1"}) {
		t.Fatalf("challenge = %+v", challenge)
	}
	if want := now.Add(loginSessionTTL); !challenge.ExpiresAt.Equal(want) {
		t.Fatalf("ExpiresAt = %v; want the default %v", challenge.ExpiresAt, want)
	}

	for name, tc := range map[string]struct{ asked, want time.Time }{
		"sooner than the default": {now.Add(time.Minute), now.Add(time.Minute)},
		"later than the default":  {now.Add(time.Hour), now.Add(loginSessionTTL)},
	} {
		r.enroller.expiresAt = tc.asked
		if got := r.begin(t); !got.ExpiresAt.Equal(tc.want) {
			t.Errorf("%s: ExpiresAt = %v; want %v", name, got.ExpiresAt, tc.want)
		}
	}
}

func TestRedeemInvitationWithFactor_PassesTheRequestThrough(t *testing.T) {
	r := newFactorRedemption(t)
	session := r.begin(t).SessionID
	out, err := r.answer("acme", session, map[string]string{"origin": "app"})
	if err != nil {
		t.Fatalf("RedeemInvitationWithFactor: %v", err)
	}
	if r.redeemed.TenantID != "acme" || r.redeemed.Token != "tok" {
		t.Fatalf("service request = %+v", r.redeemed)
	}
	if want := (transport.EnrollSubject{TenantID: "acme", UserID: 9, Username: "bob"}); len(r.enroller.verified) != 1 || r.enroller.verified[0] != want {
		t.Fatalf("verified subjects = %+v; want one %+v", r.enroller.verified, want)
	}
	proof := r.enroller.proofs[0]
	if proof.Type != transport.FactorTypeFIDO2 || string(proof.Challenge) != "challenge" || string(proof.Response) != "answer" ||
		!maps.Equal(proof.ChallengeMetadata, map[string]string{"ceremony": "c1"}) || !maps.Equal(proof.MethodMetadata, map[string]string{"origin": "app"}) {
		t.Fatalf("proof = %+v", proof)
	}
	if string(r.factor.Credential) != "aa" || r.attested.Level != auth.AttestationLevelHardware || r.attested.AAGUID != "aaguid" {
		t.Fatalf("the servicer got %+v, %+v", r.factor, r.attested)
	}
	if out.FactorSetVersion != 4 || string(out.Factor.Credential) != "aa" {
		t.Fatalf("result = %+v", out)
	}

	if _, err := r.answer("acme", session, nil); !isVerificationError(err) {
		t.Fatalf("the used session: %v; want *transport.FactorVerificationError", err)
	}
	if len(r.enroller.proofs) != 1 {
		t.Fatalf("the used session reached the enroller")
	}
}

func isVerificationError(err error) bool {
	var refused *transport.FactorVerificationError
	return errors.As(err, &refused)
}

// redeemVerbs calls each step on tr and names it.
func redeemVerbs(tr *Transport) map[string]func() error {
	return map[string]func() error{
		"BeginRedeemInvitationWithFactor": func() error {
			_, err := tr.BeginRedeemInvitationWithFactor(context.Background(), &transport.BeginRedeemInvitationFactorRequest{TenantID: "acme", Token: "tok", Type: transport.FactorTypeFIDO2})
			return err
		},
		"RedeemInvitationWithFactor": func() error {
			_, err := tr.RedeemInvitationWithFactor(context.Background(), &transport.RedeemInvitationFactorRequest{
				TenantID: "acme", Token: "tok", Factor: transport.EnrollmentResponse{SessionID: "s", Response: []byte("answer")},
			})
			return err
		},
	}
}

func TestRedeemInvitationWithFactor_Refusals(t *testing.T) {
	t.Run("a service without the factor path", func(t *testing.T) {
		for _, opts := range [][]Option{
			{WithFactorEnroller(&recordingEnroller{})},
			{WithFactorEnroller(&recordingEnroller{}), WithInvitations(struct{ service.InvitationServicer }{&fakeInvitations{}})},
		} {
			for name, call := range redeemVerbs(newAuthTransport(t, opts...)) {
				assertNotImplementedError(t, call(), name)
			}
		}
	})
	t.Run("no fido2 enroller", func(t *testing.T) {
		for name, call := range redeemVerbs(newAuthTransport(t, WithFactorEnroller(nil), WithInvitations(&fakeInvitations{}))) {
			var unsupported *transport.FactorTypeUnsupportedError
			if err := call(); !errors.As(err, &unsupported) || unsupported.Type != "fido2" {
				t.Errorf("%s = %v; want *transport.FactorTypeUnsupportedError for fido2", name, err)
			}
		}
	})
	t.Run("a sealed node", func(t *testing.T) {
		r := newFactorRedemption(t, WithSealProbe(closedProbe()))
		for name, call := range redeemVerbs(r.tr) {
			var sealed *BarrierSealedError
			if err := call(); !errors.As(err, &sealed) {
				t.Errorf("%s = %v; want *BarrierSealedError", name, err)
			}
		}
		if len(r.steps) != 0 {
			t.Errorf("a sealed node reached the servicer: %v", r.steps)
		}
	})
	t.Run("a refusing context binder is not asked", func(t *testing.T) {
		bound := 0
		r := newFactorRedemption(t, WithContextBinder(func(ctx context.Context) (context.Context, error) {
			bound++
			return ctx, errors.New("no caller")
		}))
		if _, err := r.answer("acme", r.begin(t).SessionID, nil); err != nil {
			t.Fatalf("RedeemInvitationWithFactor: %v", err)
		}
		if bound != 0 || len(r.steps) != 2 {
			t.Fatalf("binder calls = %d, steps = %v; want 0 and both verbs at the servicer", bound, r.steps)
		}
	})
	t.Run("nil request", func(t *testing.T) {
		r := newFactorRedemption(t)
		_, beginErr := r.tr.BeginRedeemInvitationWithFactor(context.Background(), nil)
		_, redeemErr := r.tr.RedeemInvitationWithFactor(context.Background(), nil)
		for _, err := range []error{beginErr, redeemErr} {
			var refused *transport.RequestError
			if !errors.As(err, &refused) {
				t.Errorf("err = %v; want *transport.RequestError", err)
			}
		}
	})
	t.Run("another factor type", func(t *testing.T) {
		r := newFactorRedemption(t)
		_, err := r.tr.BeginRedeemInvitationWithFactor(context.Background(), &transport.BeginRedeemInvitationFactorRequest{TenantID: "acme", Token: "tok", Type: transport.FactorTypeMTLS})
		var unsupported *transport.FactorTypeUnsupportedError
		if !errors.As(err, &unsupported) || unsupported.Type != "mtls" || len(r.steps) != 0 {
			t.Fatalf("err = %v, steps = %v; want mtls refused before the servicer", err, r.steps)
		}
	})
	t.Run("an empty session or response", func(t *testing.T) {
		r := newFactorRedemption(t)
		for name, factor := range map[string]transport.EnrollmentResponse{
			"session":  {Response: []byte("answer")},
			"response": {SessionID: "s"},
		} {
			_, err := r.tr.RedeemInvitationWithFactor(context.Background(), &transport.RedeemInvitationFactorRequest{TenantID: "acme", Token: "tok", Factor: factor})
			if !isVerificationError(err) || len(r.steps) != 0 {
				t.Errorf("empty %s: err = %v, steps = %v", name, err, r.steps)
			}
		}
	})
	t.Run("the servicer and the enroller refuse", func(t *testing.T) {
		invalid := &service.InvitationInvalidError{}
		tr := newAuthTransport(t, WithFactorEnroller(&recordingEnroller{}), WithInvitations(&fakeInvitations{
			prepareFactorFn: func(context.Context, *service.PrepareInvitationFactorRequest) (*service.InvitationFactorSubject, error) {
				return nil, invalid
			},
			redeemFactorFn: func(context.Context, *service.RedeemInvitationFactorRequest) (*service.RedeemedInvitationFactor, error) {
				return nil, invalid
			},
		}))
		for name, call := range redeemVerbs(tr) {
			if err := call(); !errors.Is(err, error(invalid)) {
				t.Errorf("%s = %v; want the servicer's refusal", name, err)
			}
		}
		r := newFactorRedemption(t)
		r.enroller.beginErr = errors.New("no authenticator")
		if err := redeemVerbs(r.tr)["BeginRedeemInvitationWithFactor"](); !errors.Is(err, r.enroller.beginErr) {
			t.Errorf("begin = %v; want the enroller's error", err)
		}
		if n := len(r.tr.enrollSessions.sessions); n != 0 {
			t.Errorf("%d sessions stored for a failed begin", n)
		}
	})

	for name, tc := range map[string]struct {
		tenantID string
		change   func(r *factorRedemption, session *string)
	}{
		"a session of another tenant":     {"globex", func(*factorRedemption, *string) {}},
		"a session of another invitation": {"acme", func(r *factorRedemption, _ *string) { r.subject.InvitationID = "inv-2" }},
		"a session of another user":       {"acme", func(r *factorRedemption, _ *string) { r.subject.UserID = 10 }},
		"a missing session":               {"acme", func(_ *factorRedemption, session *string) { *session = "unknown" }},
		"an expired session": {"acme", func(r *factorRedemption, _ *string) {
			r.tr.nowFunc = func() time.Time { return time.Now().Add(loginSessionTTL + time.Minute) }
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFactorRedemption(t)
			session := r.begin(t).SessionID
			tc.change(r, &session)
			if _, err := r.answer(tc.tenantID, session, nil); !isVerificationError(err) {
				t.Fatalf("err = %v; want *transport.FactorVerificationError", err)
			}
			if len(r.enroller.proofs) != 0 {
				t.Fatal("the enroller was asked to verify")
			}
		})
	}
}

// TestRedeemInvitationWithFactor_SessionStateIsServerOwned: what the enroller
// verifies against is what it issued, whatever the caller sends or either side
// does to the copies it holds.
func TestRedeemInvitationWithFactor_SessionStateIsServerOwned(t *testing.T) {
	issued := map[string]string{"ceremony": "c1", "rp": "example"}
	for name, tc := range map[string]struct {
		tamper func(e *recordingEnroller, c *transport.EnrollmentChallenge)
		sent   map[string]string
	}{
		"the caller names the server's keys": {
			tamper: func(*recordingEnroller, *transport.EnrollmentChallenge) {},
			sent:   map[string]string{"ceremony": "forged", "rp": "forged", "origin": "app"},
		},
		"the enroller overwrites what it returned": {
			tamper: func(e *recordingEnroller, _ *transport.EnrollmentChallenge) {
				clear(e.challenge)
				e.metadata["ceremony"] = "changed"
				delete(e.metadata, "rp")
			},
			sent: map[string]string{"origin": "app"},
		},
		"the caller overwrites what it received": {
			tamper: func(_ *recordingEnroller, c *transport.EnrollmentChallenge) {
				clear(c.Challenge)
				c.ChallengeMetadata["ceremony"] = "changed"
				c.ChallengeMetadata["added"] = "x"
			},
			sent: map[string]string{"origin": "app"},
		},
		"the caller sends no metadata": {
			tamper: func(*recordingEnroller, *transport.EnrollmentChallenge) {},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFactorRedemption(t)
			r.enroller.metadata = maps.Clone(issued)
			challenge := r.begin(t)
			tc.tamper(r.enroller, challenge)
			if _, err := r.answer("acme", challenge.SessionID, maps.Clone(tc.sent)); err != nil {
				t.Fatalf("RedeemInvitationWithFactor: %v", err)
			}
			proof := r.enroller.proofs[0]
			if !bytes.Equal(proof.Challenge, []byte("challenge")) || !maps.Equal(proof.ChallengeMetadata, issued) {
				t.Errorf("verified against %q, %v; want what was issued", proof.Challenge, proof.ChallengeMetadata)
			}
			if !maps.Equal(proof.MethodMetadata, tc.sent) {
				t.Errorf("MethodMetadata = %v; want %v as sent", proof.MethodMetadata, tc.sent)
			}
		})
	}
}
