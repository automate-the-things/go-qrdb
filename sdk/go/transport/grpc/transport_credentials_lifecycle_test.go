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
	"errors"
	"net"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleCredentialServicer serves the lifecycle verbs on top of the plain
// credential fake and records what the server asked of it.
type lifecycleCredentialServicer struct {
	*fakeCredentialServicer
	err      error
	op       string
	name     string
	versions []uint64
	md       map[string]string
	info     *credentials.CredentialInfo
}

func (l *lifecycleCredentialServicer) CredentialSoftDelete(_ context.Context, name string) error {
	l.op, l.name = "soft-delete", name
	return l.err
}

func (l *lifecycleCredentialServicer) CredentialUndelete(_ context.Context, name string) error {
	l.op, l.name = "undelete", name
	return l.err
}

func (l *lifecycleCredentialServicer) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	l.op, l.name, l.versions = "destroy", name, versions
	return l.err
}

func (l *lifecycleCredentialServicer) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	l.op, l.name, l.md = "metadata", name, md
	return l.err
}

func (l *lifecycleCredentialServicer) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	l.op, l.name = "describe", name
	if l.err != nil {
		return nil, l.err
	}
	return l.info, nil
}

func startLifecycleServer(t *testing.T, svc *lifecycleCredentialServicer) *Transport {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterCredentialService(svc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, closeConn := connectCredentialTransport(t, lis.Addr().String())
	t.Cleanup(closeConn)
	return tr
}

func newLifecycleServicer() *lifecycleCredentialServicer {
	return &lifecycleCredentialServicer{
		fakeCredentialServicer: &fakeCredentialServicer{},
		info:                   &credentials.CredentialInfo{Name: "db"},
	}
}

// lifecycleCalls makes each lifecycle call for credential "db"; nilReq
// makes it with a nil request.
var lifecycleCalls = map[string]func(tr *Transport, nilReq bool) error{
	"soft-delete": func(tr *Transport, nilReq bool) error {
		req := &transport.CredentialSoftDeleteRequest{Name: "db"}
		if nilReq {
			req = nil
		}
		return tr.CredentialSoftDelete(context.Background(), req)
	},
	"undelete": func(tr *Transport, nilReq bool) error {
		req := &transport.CredentialUndeleteRequest{Name: "db"}
		if nilReq {
			req = nil
		}
		return tr.CredentialUndelete(context.Background(), req)
	},
	"destroy": func(tr *Transport, nilReq bool) error {
		req := &transport.CredentialDestroyVersionsRequest{Name: "db", Versions: []uint64{3, 8}}
		if nilReq {
			req = nil
		}
		return tr.CredentialDestroyVersions(context.Background(), req)
	},
	"metadata": func(tr *Transport, nilReq bool) error {
		req := &transport.CredentialSetMetadataRequest{Name: "db", Metadata: map[string]string{"owner": "ops"}}
		if nilReq {
			req = nil
		}
		return tr.CredentialSetMetadata(context.Background(), req)
	},
	"describe": func(tr *Transport, nilReq bool) error {
		req := &transport.CredentialDescribeRequest{Name: "db"}
		if nilReq {
			req = nil
		}
		_, err := tr.CredentialDescribe(context.Background(), req)
		return err
	},
}

func TestCredentialLifecycle_SendsTheRequest(t *testing.T) {
	svc := newLifecycleServicer()
	tr := startLifecycleServer(t, svc)
	for op, call := range lifecycleCalls {
		svc.op, svc.name = "", ""
		if err := call(tr, false); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		if svc.op != op || svc.name != "db" {
			t.Fatalf("%s: server saw op %q name %q", op, svc.op, svc.name)
		}
	}
	if len(svc.versions) != 2 || svc.versions[0] != 3 || svc.versions[1] != 8 {
		t.Fatalf("versions = %v, want [3 8]", svc.versions)
	}
	if len(svc.md) != 1 || svc.md["owner"] != "ops" {
		t.Fatalf("metadata = %v", svc.md)
	}
}

func TestCredentialDescribe_DecodesTheResponse(t *testing.T) {
	deleted := time.Unix(1_800_000_000, 99).UTC()
	svc := newLifecycleServicer()
	svc.info = &credentials.CredentialInfo{
		Name:           "db",
		CurrentVersion: 4,
		DeletedAt:      deleted,
		Destroyed:      []uint64{1, 2},
		Metadata:       map[string]string{"owner": "ops"},
	}
	tr := startLifecycleServer(t, svc)
	resp, err := tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Name != "db" || resp.CurrentVersion != 4 || len(resp.Destroyed) != 2 || resp.Metadata["owner"] != "ops" {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.DeletedAt == nil || !resp.DeletedAt.Equal(deleted) {
		t.Fatalf("DeletedAt = %v, want %v", resp.DeletedAt, deleted)
	}

	svc.info.DeletedAt = time.Time{}
	resp, err = tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.DeletedAt != nil {
		t.Fatalf("DeletedAt = %v, want nil for a live credential", resp.DeletedAt)
	}
}

func TestCredentialLifecycle_NotFoundIsKeyNotFound(t *testing.T) {
	svc := newLifecycleServicer()
	svc.err = credentials.ErrCredentialNotFound
	tr := startLifecycleServer(t, svc)
	for op, call := range lifecycleCalls {
		var nf *transport.KeyNotFoundError
		if err := call(tr, false); !errors.As(err, &nf) {
			t.Fatalf("%s: err = %v, want *KeyNotFoundError", op, err)
		}
	}
}

func TestCredentialLifecycle_DeletedIsFailedPrecondition(t *testing.T) {
	svc := newLifecycleServicer()
	svc.err = credentials.ErrCredentialDeleted
	tr := startLifecycleServer(t, svc)
	for op, call := range lifecycleCalls {
		err := call(tr, false)
		var re *transport.RequestError
		if !errors.As(err, &re) || re.StatusCode != int(codes.FailedPrecondition) {
			t.Fatalf("%s: err = %v, want RequestError with FailedPrecondition", op, err)
		}
	}
}

func TestCredentialLifecycle_NilRequestRefusedBeforeTheWire(t *testing.T) {
	svc := newLifecycleServicer()
	tr := startLifecycleServer(t, svc)
	for op, call := range lifecycleCalls {
		var re *transport.RequestError
		if err := call(tr, true); !errors.As(err, &re) {
			t.Fatalf("%s: err = %v, want *RequestError", op, err)
		}
	}
	if svc.op != "" {
		t.Fatalf("server called on a nil request: %s", svc.op)
	}
}

func TestCredentialLifecycle_ClosedTransportRefused(t *testing.T) {
	closed := &Transport{}
	closed.closed.Store(true)
	for op, call := range lifecycleCalls {
		var ce *transport.ClosedError
		if err := call(closed, false); !errors.As(err, &ce) {
			t.Fatalf("%s: err = %v, want *ClosedError", op, err)
		}
	}
}
