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
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCredentialKeys_Frames(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	answer, err := proto.Marshal(&pb.CredentialKeyStatusResponse{Wrappings: []*pb.CredentialKeyWrapping{
		{ReplicaId: 2, TenantId: "acme", Wrapper: "kms", CreatedAtUnixNano: at.UnixNano()},
	}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	frames := &lifecycleFrames{answer: answer}
	tr := NewFrameTransport("", frames.send)
	if err := tr.RewrapCredentialKey(context.Background()); err != nil {
		t.Fatalf("rewrap: %v", err)
	}
	got, err := tr.CredentialKeyStatus(context.Background())
	if err != nil {
		t.Fatalf("key status: %v", err)
	}
	want := &transport.CredentialKeyStatusResponse{Wrappings: []transport.CredentialKeyWrapping{
		{ReplicaID: 2, TenantID: "acme", Wrapper: "kms", CreatedAt: at},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("key status = %+v, want %+v", got, want)
	}
	if verbs := []string{"credential.RewrapKey", "credential.KeyStatus"}; !reflect.DeepEqual(frames.verbs, verbs) {
		t.Fatalf("verbs = %v, want %v", frames.verbs, verbs)
	}
}

func TestCredentialKeys_FrameErrors(t *testing.T) {
	failing := NewFrameTransport("", (&lifecycleFrames{err: failure{}}).send)
	if err := failing.RewrapCredentialKey(context.Background()); !errors.As(err, new(failure)) {
		t.Fatalf("rewrap = %v, want the sender's failure", err)
	}
	if _, err := failing.CredentialKeyStatus(context.Background()); !errors.As(err, new(failure)) {
		t.Fatalf("key status = %v, want the sender's failure", err)
	}
	garbled := NewFrameTransport("", (&lifecycleFrames{answer: []byte{0xff, 0xff, 0xff}}).send)
	if _, err := garbled.CredentialKeyStatus(context.Background()); !errors.As(err, new(*unmarshalError)) {
		t.Fatalf("key status = %v, want an unmarshal error", err)
	}
}
