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

package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/policytest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/policywire"
)

// startPolicyServer answers the abacpolicy.* methods from a real
// PolicyService, converting with policywire exactly as
// pkg/api/quic/handlers_policy.go does.
func startPolicyServer(t *testing.T) *Transport {
	t.Helper()
	svc, err := service.NewPolicyService(dekStores{})
	if err != nil {
		t.Fatal(err)
	}
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	reply := func(m proto.Message, err error) (uint16, []byte) {
		if err != nil {
			return wire.StatusFailedPrecondition, []byte(err.Error())
		}
		out, merr := proto.Marshal(m)
		if merr != nil {
			return wire.StatusError, []byte(merr.Error())
		}
		return wire.StatusOK, out
	}
	document := func(p *abac.Policy, err error) (uint16, []byte) {
		if err != nil {
			return reply(nil, err)
		}
		m, err := policywire.ToProto(p)
		return reply(m, err)
	}
	documentResponder := func(op func(*abac.Policy) (*abac.Policy, error)) wireResponder {
		return func(payload []byte) (uint16, []byte) {
			var in pb.ABACPolicy
			if err := proto.Unmarshal(payload, &in); err != nil {
				return wire.StatusInvalidArgument, []byte(err.Error())
			}
			p, err := policywire.FromProto(&in)
			if err != nil {
				return wire.StatusInvalidArgument, []byte(err.Error())
			}
			return document(op(p))
		}
	}
	srv.SetResponder("abacpolicy.Create", documentResponder(func(p *abac.Policy) (*abac.Policy, error) {
		return svc.CreatePolicy(ctx, p)
	}))
	srv.SetResponder("abacpolicy.Update", documentResponder(func(p *abac.Policy) (*abac.Policy, error) {
		return svc.UpdatePolicy(ctx, p)
	}))
	srv.SetResponder("abacpolicy.Get", func(payload []byte) (uint16, []byte) {
		var in pb.ABACPolicyRequest
		if err := proto.Unmarshal(payload, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		return document(svc.GetPolicy(ctx, in.GetTenantId(), in.GetName()))
	})
	srv.SetResponder("abacpolicy.List", func(payload []byte) (uint16, []byte) {
		var in pb.ABACPolicyListRequest
		if err := proto.Unmarshal(payload, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		page, err := svc.ListPolicies(ctx, in.GetTenantId(), in.GetPageToken(), int(in.GetPageSize()))
		if err != nil {
			return reply(nil, err)
		}
		return reply(policywire.ListToProto(page.Policies, page.NextPageToken, page.Total))
	})
	srv.SetResponder("abacpolicy.Delete", func(payload []byte) (uint16, []byte) {
		var in pb.ABACPolicyRequest
		if err := proto.Unmarshal(payload, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		if err := svc.DeletePolicy(ctx, in.GetTenantId(), in.GetName()); err != nil {
			return reply(nil, err)
		}
		return wire.StatusOK, []byte{}
	})
	return tr
}

func quicTestPolicy(name string, enabled *bool) *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: name},
		Spec: abac.PolicySpec{
			Enabled:  enabled,
			Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
			Rules: []abac.Rule{{
				Name:      "deny-secrets",
				Effect:    abac.EffectDeny,
				Actions:   []string{"read"},
				Resources: []string{"/secrets/**"},
				When:      []abac.Condition{{Expression: `subject.department == "finance"`}},
			}},
		},
	}
}

func TestQUICPolicy_QuotaRefusalIsTyped(t *testing.T) {
	svc := policytest.Capped(t)
	srv, tr := startE2EServer(t)
	srv.SetFrameResponder("abacpolicy.Create", func(payload []byte) (uint16, []byte) {
		var in pb.ABACPolicy
		if err := proto.Unmarshal(payload, &in); err != nil {
			return wire.StatusInvalidArgument, nil
		}
		p, err := policywire.FromProto(&in)
		if err != nil {
			return wire.StatusInvalidArgument, nil
		}
		stored, err := svc.CreatePolicy(context.Background(), p)
		if err != nil {
			reason, md, _ := errclass.Refusal(err)
			body, _ := wire.EncodeErrorPayload(wire.StatusResourceExhausted, wire.ErrorPayload{
				Message: err.Error(),
				Info:    &wire.ErrorInfo{Domain: transport.RefusalDomain, Reason: reason, Metadata: md},
			})
			return wire.StatusResourceExhausted, body
		}
		out, err := policywire.ToProto(stored)
		if err != nil {
			return wire.StatusError, nil
		}
		return wire.StatusOK, mustMarshal(out)
	})
	policytest.RequireTypedRefusal(t, tr.CreateABACPolicy, func(name string) *abac.Policy { return quicTestPolicy(name, nil) })
}

// TestQUICPolicy_ListPages lists more policies than the page size: one
// page with the total and a token, and the token returns the rest once.
func TestQUICPolicy_ListPages(t *testing.T) {
	tr := startPolicyServer(t)
	ctx := context.Background()
	for _, name := range []string{"c", "a", "b"} {
		if _, err := tr.CreateABACPolicy(ctx, quicTestPolicy(name, nil)); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	first, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageSize: 2})
	if err != nil || len(first.Policies) != 2 || first.Policies[0].Metadata.Name != "a" || first.Policies[1].Metadata.Name != "b" ||
		first.NextPageToken == "" || first.Total != 3 {
		t.Fatalf("first page = %+v, %v; want a and b, a token and total 3", first, err)
	}
	last, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageSize: 2, PageToken: first.NextPageToken})
	if err != nil || len(last.Policies) != 1 || last.Policies[0].Metadata.Name != "c" || last.NextPageToken != "" || last.Total != 3 {
		t.Fatalf("last page = %+v, %v; want c, no token and total 3", last, err)
	}
	if _, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageToken: "%%"}); err == nil {
		t.Fatal("a page token the server did not issue must be refused")
	}
}

// A server without policy paging answers with every policy and no total.
func TestQUICPolicy_UnpagedListNeedsServerCapability(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("abacpolicy.List", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.ABACPolicyListResponse{
			Policies: []*pb.ABACPolicy{{Metadata: &pb.ABACPolicyMetadata{Name: "p"}}},
		})
	})
	page, err := tr.ListABACPolicies(context.Background(), &transport.ABACPolicyListRequest{PageSize: 1})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("list = %+v, %v, want *transport.CapabilityUnsupportedError", page, err)
	}
}

func TestQUICPolicy_LifecycleOverTheWire(t *testing.T) {
	tr := startPolicyServer(t)
	ctx := context.Background()

	if p, err := tr.CreateABACPolicy(ctx, quicTestPolicy("p", nil)); err != nil || p.Metadata.Name != "p" || p.Metadata.Created.IsZero() {
		t.Fatalf("create = %+v, %v", p, err)
	}
	if p, err := tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"}); err != nil || len(p.Spec.Rules[0].When) != 1 {
		t.Fatalf("get = %+v, %v", p, err)
	}
	off := false
	if p, err := tr.UpdateABACPolicy(ctx, quicTestPolicy("p", &off)); err != nil || p.Spec.Enabled == nil || *p.Spec.Enabled {
		t.Fatalf("update = %+v, %v", p, err)
	}
	if list, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{}); err != nil || len(list.Policies) != 1 {
		t.Fatalf("list = %+v, %v", list, err)
	}
	if err := tr.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	list, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{})
	if err != nil || list.Policies == nil || len(list.Policies) != 0 {
		t.Fatalf("list after delete = %#v, %v, want an empty array", list, err)
	}
	if _, err := tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"}); err == nil {
		t.Fatal("get after delete must fail")
	}
}

func TestQUICPolicy_NilRequestsAndClosed(t *testing.T) {
	tr := startPolicyServer(t)
	ctx := context.Background()
	checks := map[string]error{}
	_, checks["create"] = tr.CreateABACPolicy(ctx, nil)
	_, checks["get"] = tr.GetABACPolicy(ctx, nil)
	_, checks["list"] = tr.ListABACPolicies(ctx, nil)
	_, checks["update"] = tr.UpdateABACPolicy(ctx, nil)
	checks["delete"] = tr.DeleteABACPolicy(ctx, nil)
	for op, err := range checks {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v", op, err)
		}
	}

	unencodable := quicTestPolicy("p", nil)
	unencodable.Spec.Subjects.Match = map[string]interface{}{"f": func() {}}
	var me *policywire.MatchEncodingError
	if _, err := tr.CreateABACPolicy(ctx, unencodable); !errors.As(err, &me) {
		t.Errorf("create of an unencodable match: %v", err)
	}

	_ = tr.Close()
	closed := map[string]error{}
	_, closed["create"] = tr.CreateABACPolicy(ctx, quicTestPolicy("p", nil))
	_, closed["get"] = tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"})
	_, closed["list"] = tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{})
	_, closed["update"] = tr.UpdateABACPolicy(ctx, quicTestPolicy("p", nil))
	closed["delete"] = tr.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"})
	for op, err := range closed {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s after close: %v", op, err)
		}
	}
}
