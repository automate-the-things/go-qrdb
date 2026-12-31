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
	"errors"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestDatabaseScale_Branches: no database service is refused, the service's
// error is mapped, and a scaled database is returned.
func TestDatabaseScale_Branches(t *testing.T) {
	ctx := context.Background()
	req := &pb.DatabaseScaleRequest{Name: "orders", TargetReplicas: 3}
	if _, err := (&qrdbServiceServer{}).DatabaseScale(ctx, req); err == nil {
		t.Fatal("DatabaseScale with no database service: want an error")
	}
	failing := &qrdbServiceServer{databaseSvc: &mockDatabaseService{updateErr: errors.New("scale refused")}}
	if _, err := failing.DatabaseScale(ctx, req); err == nil {
		t.Fatal("DatabaseScale with a failing service: want an error")
	}
	ok := &qrdbServiceServer{databaseSvc: &mockDatabaseService{updateResult: &database.DatabaseInfo{Name: "orders"}}}
	resp, err := ok.DatabaseScale(ctx, req)
	if err != nil || resp == nil {
		t.Fatalf("DatabaseScale: resp=%v err=%v, want a database", resp, err)
	}
}

// TestVectorUpdateNamespace_Branches: with no vector service the handler
// refuses; malformed index parameters or metadata are refused; a well-formed
// update reaches the vector service.
func TestVectorUpdateNamespace_Branches(t *testing.T) {
	ctx := context.Background()
	if _, err := (&qrdbServiceServer{}).VectorUpdateNamespace(ctx, &pb.VectorUpdateNamespaceRequest{Namespace: "n"}); err == nil {
		t.Fatal("VectorUpdateNamespace with no vector service: want an error")
	}
	srv := &qrdbServiceServer{vectorSvc: &mockVectorService{}}
	for _, bad := range []*pb.VectorUpdateNamespaceRequest{
		{Namespace: "n", IndexParamsJson: "{"},
		{Namespace: "n", MetadataJson: "{"},
	} {
		if _, err := srv.VectorUpdateNamespace(ctx, bad); err == nil {
			t.Fatalf("VectorUpdateNamespace(%v): want a parse error", bad)
		}
	}
	resp, err := srv.VectorUpdateNamespace(ctx, &pb.VectorUpdateNamespaceRequest{
		Namespace: "n", Dimension: 4, IndexParamsJson: `{"m":16}`, MetadataJson: `{"owner":"acme"}`,
	})
	if err != nil || !resp.GetUpdated() || !resp.GetRequiresRebuild() {
		t.Fatalf("VectorUpdateNamespace: resp=%v err=%v, want updated with a rebuild", resp, err)
	}
}
