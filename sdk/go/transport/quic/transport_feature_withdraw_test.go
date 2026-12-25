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

package quic

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestE2E_WithdrawFeature_Converts(t *testing.T) {
	srv, tr := startE2EServer(t)
	// asked is written on the server's stream goroutine and read here.
	var asked atomic.Pointer[string]
	srv.SetResponder("admin.WithdrawFeature", func(payload []byte) (uint16, []byte) {
		var req pb.WithdrawFeatureRequest
		if err := proto.Unmarshal(payload, &req); err != nil {
			return wire.StatusInvalidArgument, nil
		}
		f := req.GetFeature()
		asked.Store(&f)
		return wire.StatusOK, mustMarshal(&pb.WithdrawFeatureResponse{
			NodeId: "node-a", Feature: f, Decision: "withdrawn", WithdrawnBy: []uint64{1, 2},
		})
	})

	got, err := tr.WithdrawFeature(context.Background(), "example-feature")
	if err != nil {
		t.Fatalf("WithdrawFeature: %v", err)
	}
	if f := asked.Load(); f == nil || *f != "example-feature" {
		t.Fatalf("the server was asked to withdraw %v, want example-feature", f)
	}
	if got.NodeID != "node-a" || got.Feature != "example-feature" || got.Decision != "withdrawn" || !slices.Equal(got.WithdrawnBy, []uint64{1, 2}) {
		t.Fatalf("WithdrawFeature = %+v, want node-a example-feature withdrawn [1 2]", got)
	}
}

// An error frame carrying a withdrawal refusal reaches the caller as a
// RequestError whose reason and metadata rebuild the typed featuregate error.
func TestMapWireError_CarriesTheWithdrawRefusals(t *testing.T) {
	cases := []struct {
		status  uint16
		reason  string
		want    error
		rebuild func(map[string]string) error
	}{
		{wire.StatusFailedPrecondition, featuregate.ReasonWithdrawActivated, &featuregate.WithdrawActivatedError{Feature: "example-feature"},
			func(md map[string]string) error { return featuregate.WithdrawActivatedFromMetadata(md) }},
		{wire.StatusInvalidArgument, featuregate.ReasonUnknownFeature, &featuregate.UnknownFeatureError{Feature: "example-feature"},
			func(md map[string]string) error { return featuregate.UnknownFeatureFromMetadata(md) }},
	}
	for _, c := range cases {
		body, err := wire.EncodeErrorPayload(c.status, wire.ErrorPayload{
			Message: c.want.Error(),
			Info:    &wire.ErrorInfo{Domain: transport.RefusalDomain, Reason: c.reason, Metadata: map[string]string{"feature": "example-feature"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		err = mapWireError("admin.WithdrawFeature", c.status, body)
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Reason != c.reason {
			t.Fatalf("WithdrawFeature = %v; want a RequestError of reason %s", err, c.reason)
		}
		if got := c.rebuild(reqErr.Metadata); got.Error() != c.want.Error() {
			t.Fatalf("metadata rebuilds %v, want %v", got, c.want)
		}
	}
}

func TestE2E_WithdrawFeature_Failures(t *testing.T) {
	srv, tr := startE2EServer(t)
	var refuse atomic.Bool
	refuse.Store(true)
	srv.SetResponder("admin.WithdrawFeature", func(_ []byte) (uint16, []byte) {
		if refuse.Load() {
			return wire.StatusPermissionDenied, []byte("permission denied")
		}
		return wire.StatusOK, []byte{0xff, 0xff}
	})
	ctx := context.Background()
	if _, err := tr.WithdrawFeature(ctx, "example-feature"); err == nil {
		t.Fatal("a refused WithdrawFeature succeeded")
	}
	refuse.Store(false)
	if _, err := tr.WithdrawFeature(ctx, "example-feature"); err == nil {
		t.Fatal("an undecodable WithdrawFeature answer was accepted")
	}
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &closed) {
		t.Fatalf("WithdrawFeature on a closed transport = %v, want *transport.ClosedError", err)
	}
}
