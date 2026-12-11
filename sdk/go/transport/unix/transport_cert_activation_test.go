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

package unix

import (
	"context"
	"errors"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// certActivationStub records the cert-binding and activation requests the
// transport sends and answers each with a user, or fails it with err.
type certActivationStub struct {
	pb.UnimplementedQRDBServiceServer
	pb.UnimplementedAuthFactorServiceServer
	err         error
	activateReq *pb.ActivateWithCertBindingRequest
	removeReq   *pb.RemoveCertBindingRequest
	pendingReq  *pb.ActivatePendingRequest
	thumbReq    *pb.GetUserByCertThumbprintRequest
	enrollReq   *pb.EnrollFactorRequest
}

func (s *certActivationStub) user(id uint64) *pb.UserResponse {
	return &pb.UserResponse{
		Id:        id,
		Username:  "alice",
		Lifecycle: "active",
		Factors:   []*pb.FactorMetadata{{Id: "f1", FactorName: "piv", CreatedAt: "2026-12-01T00:00:00Z"}},
	}
}

func (s *certActivationStub) ActivateWithCertBinding(_ context.Context, req *pb.ActivateWithCertBindingRequest) (*pb.UserResponse, error) {
	s.activateReq = req
	if s.err != nil {
		return nil, s.err
	}
	return s.user(req.GetUserId()), nil
}

func (s *certActivationStub) RemoveCertBinding(_ context.Context, req *pb.RemoveCertBindingRequest) (*pb.UserResponse, error) {
	s.removeReq = req
	if s.err != nil {
		return nil, s.err
	}
	return s.user(req.GetUserId()), nil
}

func (s *certActivationStub) ActivatePending(_ context.Context, req *pb.ActivatePendingRequest) (*pb.UserResponse, error) {
	s.pendingReq = req
	if s.err != nil {
		return nil, s.err
	}
	return s.user(req.GetUserId()), nil
}

func (s *certActivationStub) GetUserByCertThumbprint(_ context.Context, req *pb.GetUserByCertThumbprintRequest) (*pb.UserResponse, error) {
	s.thumbReq = req
	if s.err != nil {
		return nil, s.err
	}
	return s.user(9), nil
}

func (s *certActivationStub) EnrollFactor(_ context.Context, req *pb.EnrollFactorRequest) (*pb.EnrollFactorResponse, error) {
	s.enrollReq = req
	if s.err != nil {
		return nil, s.err
	}
	return &pb.EnrollFactorResponse{EnrollmentId: "e1", FactorName: req.GetFactorName(), TenantId: "acme"}, nil
}

func startCertActivationStub(t *testing.T, s *certActivationStub) *Transport {
	t.Helper()
	gs := googlegrpc.NewServer()
	pb.RegisterQRDBServiceServer(gs, s)
	pb.RegisterAuthFactorServiceServer(gs, s)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = gs.Serve(lis) }()
	conn, err := googlegrpc.NewClient(lis.Addr().String(), googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		gs.Stop()
	})
	return &Transport{config: &transport.Config{Address: lis.Addr().String()}, conn: conn, client: pb.NewQRDBServiceClient(conn)}
}

func wantDecodedUser(t *testing.T, call string, got *transport.User, id uint64) {
	t.Helper()
	if got.ID != id || got.Username != "alice" || got.Lifecycle != "active" {
		t.Fatalf("%s user = %+v, want id=%d alice active", call, got, id)
	}
	want := transport.FactorMetadata{ID: "f1", FactorName: "piv", CreatedAt: "2026-12-01T00:00:00Z"}
	if len(got.Factors) != 1 || got.Factors[0] != want {
		t.Fatalf("%s factors = %+v, want [%+v]", call, got.Factors, want)
	}
}

func TestUnixActivateWithCertBinding_SendsBindingAndDecodes(t *testing.T) {
	stub := &certActivationStub{}
	tr := startCertActivationStub(t, stub)
	got, err := tr.ActivateWithCertBinding(context.Background(), 42, "spki-abc", 1893456000)
	if err != nil {
		t.Fatalf("ActivateWithCertBinding: %v", err)
	}
	r := stub.activateReq
	if r.GetUserId() != 42 || r.GetThumbprint() != "spki-abc" || r.GetNotAfterUnix() != 1893456000 {
		t.Fatalf("request = %+v, want user 42 spki-abc 1893456000", r)
	}
	wantDecodedUser(t, "ActivateWithCertBinding", got, 42)
}

func TestUnixRemoveCertBinding_SendsThumbprintAndDecodes(t *testing.T) {
	stub := &certActivationStub{}
	tr := startCertActivationStub(t, stub)
	got, err := tr.RemoveCertBinding(context.Background(), 42, "spki-abc")
	if err != nil {
		t.Fatalf("RemoveCertBinding: %v", err)
	}
	if stub.removeReq.GetUserId() != 42 || stub.removeReq.GetThumbprint() != "spki-abc" {
		t.Fatalf("request = %+v, want user 42 spki-abc", stub.removeReq)
	}
	wantDecodedUser(t, "RemoveCertBinding", got, 42)
}

func TestUnixActivatePending_SendsUserAndDecodes(t *testing.T) {
	stub := &certActivationStub{}
	tr := startCertActivationStub(t, stub)
	got, err := tr.ActivatePending(context.Background(), 7)
	if err != nil {
		t.Fatalf("ActivatePending: %v", err)
	}
	if stub.pendingReq.GetUserId() != 7 {
		t.Fatalf("request user = %d, want 7", stub.pendingReq.GetUserId())
	}
	wantDecodedUser(t, "ActivatePending", got, 7)
}

func TestUnixGetUserByCertThumbprint_SendsThumbprintAndDecodes(t *testing.T) {
	stub := &certActivationStub{}
	tr := startCertActivationStub(t, stub)
	got, err := tr.GetUserByCertThumbprint(context.Background(), "spki-abc")
	if err != nil {
		t.Fatalf("GetUserByCertThumbprint: %v", err)
	}
	if stub.thumbReq.GetThumbprint() != "spki-abc" {
		t.Fatalf("request thumbprint = %q, want spki-abc", stub.thumbReq.GetThumbprint())
	}
	wantDecodedUser(t, "GetUserByCertThumbprint", got, 9)
}

func TestUnixCertActivation_NotFoundMapsToUserNotFound(t *testing.T) {
	tr := startCertActivationStub(t, &certActivationStub{err: status.Error(codes.NotFound, "no such user")})
	ctx := context.Background()
	byID := map[string]func() error{
		"ActivateWithCertBinding": func() error { _, err := tr.ActivateWithCertBinding(ctx, 42, "spki-abc", 0); return err },
		"RemoveCertBinding":       func() error { _, err := tr.RemoveCertBinding(ctx, 42, "spki-abc"); return err },
		"ActivatePending":         func() error { _, err := tr.ActivatePending(ctx, 42); return err },
	}
	for name, call := range byID {
		var nf *transport.UserNotFoundError
		if err := call(); !errors.As(err, &nf) || nf.ID != 42 || nf.Lookup != "" {
			t.Errorf("%s = %v, want UserNotFoundError{ID: 42}", name, err)
		}
	}
	var nf *transport.UserNotFoundError
	_, err := tr.GetUserByCertThumbprint(ctx, "spki-abc")
	if !errors.As(err, &nf) || nf.Lookup != "cert_spki/spki-abc" || nf.ID != 0 {
		t.Fatalf("GetUserByCertThumbprint = %v, want UserNotFoundError{Lookup: cert_spki/spki-abc}", err)
	}
}

func TestUnixCertActivation_OtherErrorsAreNotUserNotFound(t *testing.T) {
	tr := startCertActivationStub(t, &certActivationStub{err: status.Error(codes.PermissionDenied, "denied")})
	ctx := context.Background()
	calls := map[string]func() error{
		"ActivateWithCertBinding": func() error { _, err := tr.ActivateWithCertBinding(ctx, 42, "spki-abc", 0); return err },
		"RemoveCertBinding":       func() error { _, err := tr.RemoveCertBinding(ctx, 42, "spki-abc"); return err },
		"ActivatePending":         func() error { _, err := tr.ActivatePending(ctx, 42); return err },
		"GetUserByCertThumbprint": func() error { _, err := tr.GetUserByCertThumbprint(ctx, "spki-abc"); return err },
	}
	for name, call := range calls {
		err := call()
		var nf *transport.UserNotFoundError
		if err == nil || errors.As(err, &nf) {
			t.Errorf("%s = %v, want a non-NotFound error", name, err)
		}
	}
}

func TestUnixCertActivation_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	ctx := context.Background()
	var ce *transport.ClosedError
	if _, err := tr.ActivateWithCertBinding(ctx, 1, "x", 0); !errors.As(err, &ce) {
		t.Errorf("ActivateWithCertBinding: %v", err)
	}
	if _, err := tr.ActivatePending(ctx, 1); !errors.As(err, &ce) {
		t.Errorf("ActivatePending: %v", err)
	}
}

func TestUnixEnrollFactor_MethodParamsEncodedAsStrings(t *testing.T) {
	stub := &certActivationStub{}
	tr := startCertActivationStub(t, stub)
	got, err := tr.EnrollFactor(context.Background(), &transport.EnrollFactorRequest{
		FactorName: "piv",
		Subject:    "alice",
		MethodParams: map[string]any{
			"slot":  "9a",
			"pin":   1234,
			"flags": map[string]bool{"touch": true},
		},
	})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	params := stub.enrollReq.GetMethodParams()
	want := map[string]string{"slot": "9a", "pin": "1234", "flags": `{"touch":true}`}
	if len(params) != len(want) {
		t.Fatalf("method params = %v, want %v", params, want)
	}
	for k, v := range want {
		if params[k] != v {
			t.Errorf("method param %q = %q, want %q", k, params[k], v)
		}
	}
	if got.EnrollmentID != "e1" || got.FactorName != "piv" || got.TenantID != "acme" {
		t.Fatalf("EnrollFactor = %+v, want e1 piv acme", got)
	}
}
