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
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// lifecycleCredentialService serves the lifecycle verbs on top of the plain
// credential mock and records what each was asked.
type lifecycleCredentialService struct {
	*mockCredentialService
	err      error
	op       string
	name     string
	versions []uint64
	md       map[string]string
	info     *credentials.CredentialInfo
}

func (l *lifecycleCredentialService) CredentialSoftDelete(_ context.Context, name string) error {
	l.op, l.name = "soft-delete", name
	return l.err
}

func (l *lifecycleCredentialService) CredentialUndelete(_ context.Context, name string) error {
	l.op, l.name = "undelete", name
	return l.err
}

func (l *lifecycleCredentialService) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	l.op, l.name, l.versions = "destroy", name, versions
	return l.err
}

func (l *lifecycleCredentialService) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	l.op, l.name, l.md = "metadata", name, md
	return l.err
}

func (l *lifecycleCredentialService) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	l.op, l.name = "describe", name
	if l.err != nil {
		return nil, l.err
	}
	return l.info, nil
}

type lifecycleHandler func(*Server, context.Context, []byte) ([]byte, error)

// lifecycleHandlers maps each lifecycle verb to its handler and a valid
// request for the credential "db".
var lifecycleHandlers = map[string]struct {
	h   lifecycleHandler
	req proto.Message
}{
	"soft-delete": {(*Server).handleCredentialSoftDelete, &pb.CredentialSoftDeleteRequest{Name: "db"}},
	"undelete":    {(*Server).handleCredentialUndelete, &pb.CredentialUndeleteRequest{Name: "db"}},
	"destroy":     {(*Server).handleCredentialDestroyVersions, &pb.CredentialDestroyVersionsRequest{Name: "db", Versions: []uint64{2, 5}}},
	"metadata":    {(*Server).handleCredentialSetMetadata, &pb.CredentialSetMetadataRequest{Name: "db", Metadata: map[string]string{"owner": "ops"}}},
	"describe":    {(*Server).handleCredentialDescribe, &pb.CredentialDescribeRequest{Name: "db"}},
}

func newLifecycleQUICServer(l *lifecycleCredentialService) *Server {
	return NewServer(nil, nil, "localhost:0", WithCredentialService(l))
}

func TestHandleCredentialLifecycle_ForwardsTheRequest(t *testing.T) {
	for op, c := range lifecycleHandlers {
		t.Run(op, func(t *testing.T) {
			l := &lifecycleCredentialService{
				mockCredentialService: &mockCredentialService{},
				info:                  &credentials.CredentialInfo{Name: "db"},
			}
			payload, err := proto.Marshal(c.req)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.h(newLifecycleQUICServer(l), context.Background(), payload); err != nil {
				t.Fatalf("handler: %v", err)
			}
			if l.op != op || l.name != "db" {
				t.Fatalf("service saw op %q name %q", l.op, l.name)
			}
		})
	}
}

func TestHandleCredentialLifecycle_DecodesVersionsAndMetadata(t *testing.T) {
	l := &lifecycleCredentialService{mockCredentialService: &mockCredentialService{}}
	srv := newLifecycleQUICServer(l)
	payload, _ := proto.Marshal(lifecycleHandlers["destroy"].req)
	if _, err := srv.handleCredentialDestroyVersions(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if len(l.versions) != 2 || l.versions[0] != 2 || l.versions[1] != 5 {
		t.Fatalf("versions = %v, want [2 5]", l.versions)
	}
	payload, _ = proto.Marshal(lifecycleHandlers["metadata"].req)
	if _, err := srv.handleCredentialSetMetadata(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if len(l.md) != 1 || l.md["owner"] != "ops" {
		t.Fatalf("metadata = %v", l.md)
	}
}

func TestHandleCredentialDescribe_EncodesState(t *testing.T) {
	deleted := time.Unix(1_800_000_000, 42)
	l := &lifecycleCredentialService{
		mockCredentialService: &mockCredentialService{},
		info: &credentials.CredentialInfo{
			Name:           "db",
			CurrentVersion: 3,
			DeletedAt:      deleted,
			Destroyed:      []uint64{1},
			Metadata:       map[string]string{"owner": "ops"},
		},
	}
	payload, _ := proto.Marshal(&pb.CredentialDescribeRequest{Name: "db"})
	out, err := newLifecycleQUICServer(l).handleCredentialDescribe(context.Background(), payload)
	if err != nil {
		t.Fatal(err)
	}
	var resp pb.CredentialDescribeResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.GetName() != "db" || resp.GetCurrentVersion() != 3 || len(resp.GetDestroyed()) != 1 ||
		resp.GetMetadata()["owner"] != "ops" || resp.GetDeletedAtUnixNano() != deleted.UnixNano() {
		t.Fatalf("resp = %v", &resp)
	}

	// A live credential leaves deleted_at zero.
	l.info.DeletedAt = time.Time{}
	out, err = newLifecycleQUICServer(l).handleCredentialDescribe(context.Background(), payload)
	if err != nil {
		t.Fatal(err)
	}
	resp.Reset()
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.GetDeletedAtUnixNano() != 0 {
		t.Fatalf("DeletedAtUnixNano = %d, want 0", resp.GetDeletedAtUnixNano())
	}
}

func TestHandleCredentialLifecycle_ServiceErrorPassesThrough(t *testing.T) {
	for op, c := range lifecycleHandlers {
		t.Run(op, func(t *testing.T) {
			l := &lifecycleCredentialService{mockCredentialService: &mockCredentialService{}, err: credentials.ErrCredentialDeleted}
			payload, _ := proto.Marshal(c.req)
			out, err := c.h(newLifecycleQUICServer(l), context.Background(), payload)
			if !errors.Is(err, credentials.ErrCredentialDeleted) || out != nil {
				t.Fatalf("got (%v, %v), want ErrCredentialDeleted", out, err)
			}
		})
	}
}

func TestHandleCredentialLifecycle_MalformedPayloadRefused(t *testing.T) {
	for op, c := range lifecycleHandlers {
		t.Run(op, func(t *testing.T) {
			l := &lifecycleCredentialService{mockCredentialService: &mockCredentialService{}}
			_, err := c.h(newLifecycleQUICServer(l), context.Background(), []byte{0xff, 0xff, 0xff})
			var uerr *UnmarshalError
			if !errors.As(err, &uerr) {
				t.Fatalf("err = %v, want *UnmarshalError", err)
			}
			if l.op != "" {
				t.Fatalf("service called on a malformed payload: %s", l.op)
			}
		})
	}
}

func TestHandleCredentialLifecycle_NoServiceRefused(t *testing.T) {
	for op, c := range lifecycleHandlers {
		t.Run(op, func(t *testing.T) {
			payload, _ := proto.Marshal(c.req)
			_, err := c.h(NewServer(nil, nil, "localhost:0"), context.Background(), payload)
			var snc *ServiceNotConfiguredError
			if !errors.As(err, &snc) {
				t.Fatalf("err = %v, want *ServiceNotConfiguredError", err)
			}
		})
	}
}

// A credential service without the lifecycle verbs answers them as not
// supported.
func TestHandleCredentialLifecycle_PlainServiceNotSupported(t *testing.T) {
	for op, c := range lifecycleHandlers {
		t.Run(op, func(t *testing.T) {
			payload, _ := proto.Marshal(c.req)
			_, err := c.h(newCredentialTestServer(t, &mockCredentialService{}), context.Background(), payload)
			if !errors.Is(err, credentials.ErrStrategyNotSupported) {
				t.Fatalf("err = %v, want ErrStrategyNotSupported", err)
			}
		})
	}
}
