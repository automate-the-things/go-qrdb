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
	"net"
	"reflect"
	"testing"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// indexEchoCollectionServicer records the create request and answers with
// the definitions it was given and a lifecycle state.
type indexEchoCollectionServicer struct {
	service.CollectionServicer
	got *service.CreateCollectionRequest
}

func (e *indexEchoCollectionServicer) CreateCollection(_ context.Context, req *service.CreateCollectionRequest) (*service.CollectionInfo, error) {
	e.got = req
	return &service.CollectionInfo{
		Name: req.Name, Database: req.Database, Indexes: req.Indexes, StorageCodec: req.StorageCodec,
		State: service.CollectionStateCreating,
	}, nil
}

// TestGRPCCollection_IndexesSurviveTheRoundTrip covers go-qrdb#414 end to end
// on the gRPC plane: the REAL pkg/api/grpc service over a loopback listener,
// so the client, the wire message and the server mapping are covered in one
// pass.
func TestGRPCCollection_IndexesSurviveTheRoundTrip(t *testing.T) {
	rec := &indexEchoCollectionServicer{}
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterCollectionService(rec))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, cleanup := connectLLITransport(t, lis.Addr().String())
	t.Cleanup(cleanup)

	defs := []transport.CollectionIndexDefinition{{FieldName: "email", Unique: true}, {FieldName: "age", Sparse: true}}
	info, err := tr.CreateCollection(context.Background(), transport.CreateCollectionRequest{
		Database: "db", Name: "users", StorageCodec: "json", Indexes: defs,
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	want := []service.IndexDefinition{{FieldName: "email", Unique: true}, {FieldName: "age", Sparse: true}}
	if rec.got == nil || !reflect.DeepEqual(rec.got.Indexes, want) || rec.got.StorageCodec != "json" {
		t.Fatalf("server received %+v", rec.got)
	}
	if !reflect.DeepEqual(info.Indexes, defs) || info.State != transport.CollectionStateCreating || info.StorageCodec != "json" {
		t.Fatalf("client received %+v", info)
	}
}
