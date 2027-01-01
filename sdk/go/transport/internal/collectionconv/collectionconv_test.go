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

package collectionconv

import (
	"reflect"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestToCreateRequest_CarriesIndexes(t *testing.T) {
	got := ToCreateRequest(transport.CreateCollectionRequest{
		Database: "db", Name: "users", IDStrategy: "increment", StorageCodec: "json",
		Indexes: []transport.CollectionIndexDefinition{{FieldName: "email", Unique: true}, {FieldName: "age", Sparse: true}},
	})
	if got.GetStorageCodec() != "json" || len(got.GetIndexes()) != 2 {
		t.Fatalf("request not carried: %+v", got)
	}
	if got.GetIndexes()[0].GetFieldName() != "email" || !got.GetIndexes()[0].GetUnique() || !got.GetIndexes()[1].GetSparse() {
		t.Fatalf("index definitions not carried: %+v", got.GetIndexes())
	}
	if len(ToCreateRequest(transport.CreateCollectionRequest{}).GetIndexes()) != 0 {
		t.Fatal("no definitions must encode none")
	}
}

func TestToCollectionInfo_CarriesIndexesAndState(t *testing.T) {
	got := ToCollectionInfo(&pb.CollectionInfoResponse{
		Name: "users", Database: "db", IdStrategy: "unix_nano", StorageCodec: "json",
		Indexes:    []*pb.CollectionIndexDefinition{{FieldName: "email", Unique: true}},
		State:      transport.CollectionStateCreating,
		StateSince: "2026-09-25T12:00:00Z",
	})
	want := &transport.CollectionInfo{
		Name: "users", Database: "db", IDStrategy: "unix_nano", StorageCodec: "json",
		Indexes:    []transport.CollectionIndexDefinition{{FieldName: "email", Unique: true}},
		State:      transport.CollectionStateCreating,
		StateSince: "2026-09-25T12:00:00Z",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestToCollectionInfo_CarriesFieldHashSchemaAndCount(t *testing.T) {
	got := ToCollectionInfo(&pb.CollectionInfoResponse{
		Name: "users", Database: "main", IdStrategy: "auto", FieldHash: "_id",
		Schema:        map[string]string{"field": "string"},
		DocumentCount: 42,
		CreatedAt:     "2026-01-01T00:00:00Z",
	})
	if got.FieldHash != "_id" || got.DocumentCount != 42 || got.CreatedAt != "2026-01-01T00:00:00Z" {
		t.Fatalf("got %+v", got)
	}
	if !reflect.DeepEqual(got.Schema, map[string]string{"field": "string"}) {
		t.Fatalf("Schema = %v", got.Schema)
	}
}
