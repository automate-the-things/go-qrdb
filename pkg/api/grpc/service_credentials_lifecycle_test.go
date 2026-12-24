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

package grpc

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// lifecycleCredentialServicerProto serves the lifecycle verbs on top of the
// plain credential fake and records what each was asked.
type lifecycleCredentialServicerProto struct {
	*fakeCredentialServicerProto
	err      error
	op       string
	name     string
	versions []uint64
	md       map[string]string
	info     *credentials.CredentialInfo
}

func (l *lifecycleCredentialServicerProto) CredentialSoftDelete(_ context.Context, name string) error {
	l.op, l.name = "soft-delete", name
	return l.err
}

func (l *lifecycleCredentialServicerProto) CredentialUndelete(_ context.Context, name string) error {
	l.op, l.name = "undelete", name
	return l.err
}

func (l *lifecycleCredentialServicerProto) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	l.op, l.name, l.versions = "destroy", name, versions
	return l.err
}

func (l *lifecycleCredentialServicerProto) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	l.op, l.name, l.md = "metadata", name, md
	return l.err
}

func (l *lifecycleCredentialServicerProto) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	l.op, l.name = "describe", name
	if l.err != nil {
		return nil, l.err
	}
	return l.info, nil
}

// lifecycleRPCs calls each lifecycle RPC with a request for credential "db".
var lifecycleRPCs = map[string]func(*qrdbServiceServer) error{
	"soft-delete": func(s *qrdbServiceServer) error {
		_, err := s.CredentialSoftDelete(context.Background(), &pb.CredentialSoftDeleteRequest{Name: "db"})
		return err
	},
	"undelete": func(s *qrdbServiceServer) error {
		_, err := s.CredentialUndelete(context.Background(), &pb.CredentialUndeleteRequest{Name: "db"})
		return err
	},
	"destroy": func(s *qrdbServiceServer) error {
		_, err := s.CredentialDestroyVersions(context.Background(), &pb.CredentialDestroyVersionsRequest{Name: "db", Versions: []uint64{1, 4}})
		return err
	},
	"metadata": func(s *qrdbServiceServer) error {
		_, err := s.CredentialSetMetadata(context.Background(), &pb.CredentialSetMetadataRequest{Name: "db", Metadata: map[string]string{"owner": "ops"}})
		return err
	},
	"describe": func(s *qrdbServiceServer) error {
		_, err := s.CredentialDescribe(context.Background(), &pb.CredentialDescribeRequest{Name: "db"})
		return err
	},
}

func newLifecycleFake() *lifecycleCredentialServicerProto {
	return &lifecycleCredentialServicerProto{
		fakeCredentialServicerProto: &fakeCredentialServicerProto{},
		info:                        &credentials.CredentialInfo{Name: "db"},
	}
}

func TestCredentialLifecycleRPC_ForwardsTheRequest(t *testing.T) {
	for op, call := range lifecycleRPCs {
		t.Run(op, func(t *testing.T) {
			l := newLifecycleFake()
			if err := call(&qrdbServiceServer{credentialSvc: l}); err != nil {
				t.Fatalf("rpc: %v", err)
			}
			if l.op != op || l.name != "db" {
				t.Fatalf("service saw op %q name %q", l.op, l.name)
			}
			switch op {
			case "destroy":
				if len(l.versions) != 2 || l.versions[0] != 1 || l.versions[1] != 4 {
					t.Fatalf("versions = %v, want [1 4]", l.versions)
				}
			case "metadata":
				if len(l.md) != 1 || l.md["owner"] != "ops" {
					t.Fatalf("metadata = %v", l.md)
				}
			}
		})
	}
}

func TestCredentialLifecycleRPC_ServiceErrorsMapToCodes(t *testing.T) {
	cases := []struct {
		err  error
		want codes.Code
	}{
		{credentials.ErrCredentialNotFound, codes.NotFound},
		{credentials.ErrCredentialDeleted, codes.FailedPrecondition},
		{credentials.ErrInvalidMetadata, codes.InvalidArgument},
	}
	for _, c := range cases {
		for op, call := range lifecycleRPCs {
			l := newLifecycleFake()
			l.err = c.err
			if got := codeOf(call(&qrdbServiceServer{credentialSvc: l})); got != c.want {
				t.Fatalf("%s with %v: code = %s, want %s", op, c.err, got, c.want)
			}
		}
	}
}

func TestCredentialLifecycleRPC_NoServiceIsUnimplemented(t *testing.T) {
	for op, call := range lifecycleRPCs {
		if got := codeOf(call(&qrdbServiceServer{})); got != codes.Unimplemented {
			t.Fatalf("%s: code = %s, want Unimplemented", op, got)
		}
	}
}

func TestCredentialLifecycleRPC_PlainServiceIsUnimplemented(t *testing.T) {
	for op, call := range lifecycleRPCs {
		s := &qrdbServiceServer{credentialSvc: &fakeCredentialServicerProto{}}
		if got := codeOf(call(s)); got != codes.Unimplemented {
			t.Fatalf("%s: code = %s, want Unimplemented", op, got)
		}
	}
}

func TestCredentialDescribeRPC_EncodesState(t *testing.T) {
	deleted := time.Unix(1_800_000_000, 7)
	l := newLifecycleFake()
	l.info = &credentials.CredentialInfo{
		Name:           "db",
		CurrentVersion: 5,
		DeletedAt:      deleted,
		Destroyed:      []uint64{2, 3},
		Metadata:       map[string]string{"owner": "ops"},
	}
	resp, err := (&qrdbServiceServer{credentialSvc: l}).CredentialDescribe(context.Background(), &pb.CredentialDescribeRequest{Name: "db"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetName() != "db" || resp.GetCurrentVersion() != 5 || len(resp.GetDestroyed()) != 2 ||
		resp.GetMetadata()["owner"] != "ops" || resp.GetDeletedAtUnixNano() != deleted.UnixNano() {
		t.Fatalf("resp = %v", resp)
	}
}

func TestCredentialDescribeToProto_LiveCredentialHasNoDeletedAt(t *testing.T) {
	resp := CredentialDescribeToProto(&credentials.CredentialInfo{Name: "db", CurrentVersion: 1})
	if resp.GetDeletedAtUnixNano() != 0 || resp.GetName() != "db" || resp.GetCurrentVersion() != 1 {
		t.Fatalf("resp = %v", resp)
	}
}
