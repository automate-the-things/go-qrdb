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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd && !integration

package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// These tests use newMockDatabaseService (mock_services_test.go, the full
// tag set) and mockVectorService (grpc_vector_test.go, !integration), so
// they build under the intersection of both.

func TestGRPC_DatabaseScale_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithDatabaseService(newMockDatabaseService()))
	defer cleanup()

	resp, err := client.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb", TargetReplicas: 3})
	if err != nil {
		t.Fatalf("DatabaseScale: %v", err)
	}
	if resp.GetName() != "testdb" {
		t.Fatalf("name = %q, want testdb", resp.GetName())
	}
}

func TestGRPC_DatabaseScale_Error(t *testing.T) {
	db := newMockDatabaseService()
	db.updateErr = &ServiceNotConfiguredError{Service: "scale"}
	s := &qrdbServiceServer{databaseSvc: db}

	if _, err := s.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb", TargetReplicas: 3}); err == nil {
		t.Fatal("expected the service error")
	}
}

func TestGRPC_DatabaseScale_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb"})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}

func TestGRPC_VectorUpdateNamespace_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithVector(&mockVectorService{}))
	defer cleanup()

	resp, err := client.VectorUpdateNamespace(context.Background(), &pb.VectorUpdateNamespaceRequest{
		Namespace:       "ns",
		Dimension:       8,
		IndexParamsJson: `{"m":16}`,
		MetadataJson:    `{"owner":"alice"}`,
	})
	if err != nil {
		t.Fatalf("VectorUpdateNamespace: %v", err)
	}
	if !resp.GetUpdated() || !resp.GetRequiresRebuild() || resp.GetTimestamp() != 1000 {
		t.Fatalf("response = %+v, want updated, requires rebuild, timestamp 1000", resp)
	}
}

func TestGRPC_VectorUpdateNamespace_InvalidJSONIsRefused(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithVector(&mockVectorService{}))
	defer cleanup()

	for name, req := range map[string]*pb.VectorUpdateNamespaceRequest{
		"index params": {Namespace: "ns", IndexParamsJson: `{not json`},
		"metadata":     {Namespace: "ns", MetadataJson: `{not json`},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := client.VectorUpdateNamespace(context.Background(), req); err == nil {
				t.Fatal("expected invalid JSON to be refused")
			}
		})
	}
}

func TestGRPC_VectorUpdateNamespace_NilServiceIsRefused(t *testing.T) {
	client, cleanup := startTestServerFull(t)
	defer cleanup()

	if _, err := client.VectorUpdateNamespace(context.Background(), &pb.VectorUpdateNamespaceRequest{Namespace: "ns"}); err == nil {
		t.Fatal("expected an error with no vector service")
	}
}
