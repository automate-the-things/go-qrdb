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

package grpctest

import (
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// EnrollmentStartFunc is StartFunc with the enrollment-settings service, nil
// for a node that has none.
type EnrollmentStartFunc func(t *testing.T, mw *authmw.AuthMiddleware, tenants tenant.TenantServicer, enrollment *enrollpolicy.Service) *grpc.ClientConn

// TenantEnrollment drives TenantSetEnrollment and TenantGetEnrollment through
// the started transport: every change of globex's settings loses to another
// writer.
func TenantEnrollment(t *testing.T, start EnrollmentStartFunc) {
	t.Helper()
	build := func(t *testing.T, configured bool) *fixture {
		t.Helper()
		return newFixture(t, func(t *testing.T, mw *authmw.AuthMiddleware, tenants tenant.TenantServicer, _ service.TenantOnboardingServicer) *grpc.ClientConn {
			t.Helper()
			if !configured {
				return start(t, mw, tenants, nil)
			}
			return start(t, mw, tenants, servicetest.NewTenantEnrollment(t, tenants, nil, "globex"))
		})
	}
	get := func(t *testing.T, f *fixture, id string) *pb.TenantEnrollmentResponse {
		t.Helper()
		got, err := f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: id})
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		return got
	}
	set := func(t *testing.T, f *fixture, id string, required *bool) (*pb.TenantEnrollmentResponse, error) {
		t.Helper()
		return f.client.TenantSetEnrollment(callCtx(t), &pb.TenantSetEnrollmentRequest{Id: id, EkRequired: required})
	}
	endorse := func(t *testing.T, f *fixture, id string) (*pb.TenantEnrollmentResponse, error) {
		t.Helper()
		return f.client.TenantSetEnrollment(callCtx(t), &pb.TenantSetEnrollmentRequest{Id: id, EndorsementEnabled: proto.Bool(true)})
	}

	t.Run("round trip", func(t *testing.T) {
		f := build(t, true)
		if got := get(t, f, "acme"); got.GetTenantId() != "acme" || !got.GetEkRequired() || got.GetEkRequiredSet() || got.GetEndorsementEnabled() || got.GetEndorsementEnabledSet() || got.GetUpdatedAt() != "" {
			t.Fatalf("before any change = %v, want the default, not stored", got)
		}
		stored, err := set(t, f, "acme", proto.Bool(false))
		if err != nil {
			t.Fatalf("set: %v", err)
		}
		if stored.GetTenantId() != "acme" || stored.GetEkRequired() || !stored.GetEkRequiredSet() || stored.GetUpdatedBy() == "" || stored.GetUpdatedAt() == "" {
			t.Fatalf("set answered %v, want acme's stored opt-out and who set it", stored)
		}
		if got := get(t, f, "acme"); !proto.Equal(got, stored) {
			t.Fatalf("read back %v, want %v", got, stored)
		}
		both, err := endorse(t, f, "acme")
		if err != nil {
			t.Fatalf("set endorsement_enabled: %v", err)
		}
		if !both.GetEndorsementEnabled() || !both.GetEndorsementEnabledSet() || both.GetEkRequired() || !both.GetEkRequiredSet() {
			t.Fatalf("set of endorsement_enabled answered %v, want it stored beside the opt-out", both)
		}
		if got := get(t, f, "acme"); !proto.Equal(got, both) {
			t.Fatalf("read back %v, want %v", got, both)
		}
	})

	t.Run("a set names a setting", func(t *testing.T) {
		f := build(t, true)
		_, err := set(t, f, "acme", nil)
		wantCode(t, "set with no setting", err, codes.InvalidArgument)
		if get(t, f, "acme").GetEkRequiredSet() {
			t.Fatal("a refused set stored a value")
		}
	})

	t.Run("no permission", func(t *testing.T) {
		f := build(t, true)
		f.as(&auth.Identity{Subject: "nobody", TenantID: "acme"})
		_, err := set(t, f, "acme", proto.Bool(false))
		wantCode(t, "set without tenants:set_enrollment", err, codes.PermissionDenied)
		_, err = endorse(t, f, "acme")
		wantCode(t, "opt-in without tenants:set_enrollment", err, codes.PermissionDenied)
		_, err = f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: "acme"})
		wantCode(t, "get without tenants:read", err, codes.PermissionDenied)
		f.operator()
		if got := get(t, f, "acme"); got.GetEkRequiredSet() || got.GetEndorsementEnabledSet() {
			t.Fatal("a refused set stored a value")
		}
	})

	t.Run("another tenant", func(t *testing.T) {
		f := build(t, true)
		_, err := set(t, f, "globex", proto.Bool(false))
		wantCode(t, "acme admin sets globex", err, codes.PermissionDenied)
		_, err = f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: "globex"})
		wantCode(t, "acme admin reads globex", err, codes.PermissionDenied)

		f.operator()
		if stored, err := set(t, f, "acme", proto.Bool(false)); err != nil || !stored.GetEkRequiredSet() {
			t.Fatalf("operator sets acme = %v, %v, want it stored", stored, err)
		}
		if got, err := f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: "acme"}); err != nil || got.GetEkRequired() {
			t.Fatalf("operator reads acme = %v, %v, want the value it set", got, err)
		}
		_, err = set(t, f, "nosuchtenant", proto.Bool(false))
		wantCode(t, "operator sets an unknown tenant", err, codes.PermissionDenied)

		f.tenants.MakeStrict(t, "acme")
		_, err = set(t, f, "acme", proto.Bool(true))
		wantCode(t, "operator sets a strict tenant", err, codes.PermissionDenied)
		_, err = endorse(t, f, "acme")
		wantCode(t, "operator opts a strict tenant in", err, codes.PermissionDenied)
		_, err = f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: "acme"})
		wantCode(t, "operator reads a strict tenant", err, codes.PermissionDenied)
	})

	t.Run("contended", func(t *testing.T) {
		f := build(t, true)
		f.operator()
		_, err := set(t, f, "globex", proto.Bool(false))
		wantCode(t, "a set that keeps losing", err, codes.Aborted)
	})

	t.Run("not configured", func(t *testing.T) {
		f := build(t, false)
		_, err := set(t, f, "acme", proto.Bool(false))
		wantCode(t, "set", err, codes.Unimplemented)
		_, err = f.client.TenantGetEnrollment(callCtx(t), &pb.TenantGetEnrollmentRequest{Id: "acme"})
		wantCode(t, "get", err, codes.Unimplemented)
	})
}
