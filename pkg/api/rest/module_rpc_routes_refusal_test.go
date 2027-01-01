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

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
)

// answerModuleRPC serves one derived-route request whose module handler
// returns err, writing through w.
func answerModuleRPC(w http.ResponseWriter, err error) {
	b := moduleRESTBinding{FullMethod: "/restderive.v1.Echo/Put"}
	gm := grpc.MethodDesc{MethodName: "Put", Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
		return nil, err
	}}
	moduleRPCHandler(b, nil, gm)(w, httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put", strings.NewReader(`{}`)))
}

// A module that refuses with a gRPC Canceled status answers 500, the status
// mapHTTPError gives the Canceled class (#2512).
func TestModuleRPCHandler_CanceledStatusAnswers500(t *testing.T) {
	rec := httptest.NewRecorder()
	answerModuleRPC(rec, status.Error(codes.Canceled, "gone"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d %s, want 500", rec.Code, rec.Body.String())
	}
}

// A module's NotAReplica refusal, a gRPC Unavailable status carrying the
// replica-forwarding ErrorInfo, keeps its detail on the derived route, so
// the REST replica forwarder's catcher reads it as a refusal it can forward
// (#2512).
func TestModuleRPCHandler_NotAReplicaStatusReachesTheForwarder(t *testing.T) {
	want := &placement.NotAReplicaError{
		TenantID: "acme", Database: "orders", ShardID: 42, NodeID: "node-3", LeaderReplicaID: 2,
		Replicas: []placement.Replica{{ReplicaID: 2, NodeID: "node-2", RaftAddr: "192.0.2.2:7000"}},
	}
	st, err := status.New(codes.Unavailable, "not a replica").WithDetails(&errdetails.ErrorInfo{
		Domain: replicaforward.ErrorDomain, Reason: replicaforward.ReasonNotAReplica,
		Metadata: replicaforward.NotAReplicaMetadata(want),
	})
	if err != nil {
		t.Fatalf("status details: %v", err)
	}
	rec := httptest.NewRecorder()
	c := newRefusalCatcher(rec)
	answerModuleRPC(c, st.Err())
	got, ok := c.refusal()
	if !ok {
		t.Fatalf("catcher holds no NotAReplica refusal (status %d)", c.status)
	}
	if got.ShardID != want.ShardID || got.NodeID != want.NodeID || len(got.Replicas) != 1 || got.Replicas[0].NodeID != "node-2" {
		t.Fatalf("refusal = %+v, want %+v", got, want)
	}
}

// The same refusal from another ErrorInfo domain, or from none, is not
// qrdb's: the catcher holds no refusal to forward, and the module's 503
// reaches the caller as it was written, its domain with it.
func TestModuleRPCHandler_NotAReplicaFromAnotherDomainPassesThrough(t *testing.T) {
	md := replicaforward.NotAReplicaMetadata(&placement.NotAReplicaError{
		TenantID: "acme", Database: "orders", ShardID: 42, NodeID: "node-3", LeaderReplicaID: 2,
		Replicas: []placement.Replica{{ReplicaID: 2, NodeID: "node-2", RaftAddr: "192.0.2.2:7000"}},
	})
	for _, domain := range []string{"example.com", ""} {
		st, err := status.New(codes.Unavailable, "not a replica").WithDetails(&errdetails.ErrorInfo{
			Domain: domain, Reason: replicaforward.ReasonNotAReplica, Metadata: md,
		})
		if err != nil {
			t.Fatalf("status details: %v", err)
		}
		rec := httptest.NewRecorder()
		c := newRefusalCatcher(rec)
		answerModuleRPC(c, st.Err())
		if got, ok := c.refusal(); ok {
			t.Fatalf("domain %q: catcher holds refusal %+v, want none", domain, got)
		}
		c.release()
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("domain %q: status = %d %s, want the original 503", domain, rec.Code, rec.Body.String())
		}
		var body errorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("domain %q: body %q: %v", domain, rec.Body.String(), err)
		}
		if body.Error != "not a replica" || body.Domain != domain {
			t.Fatalf("domain %q: body = %+v, want the module's message and domain", domain, body)
		}
	}
}
