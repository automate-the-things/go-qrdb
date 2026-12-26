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

package collectionpb

import (
	"reflect"
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestCreateRequestFromProto_CarriesIndexes(t *testing.T) {
	got := CreateRequestFromProto(&pb.CreateCollectionRequest{
		Database: "db", Name: "users", IdStrategy: "increment", FieldHash: "f", StorageCodec: "json",
		Indexes: []*pb.CollectionIndexDefinition{{FieldName: "email", Unique: true}, {FieldName: "age", Sparse: true}},
	})
	want := &service.CreateCollectionRequest{
		Database: "db", Name: "users", IDStrategy: "increment", FieldHash: "f", StorageCodec: "json",
		Indexes: []service.IndexDefinition{{FieldName: "email", Unique: true}, {FieldName: "age", Sparse: true}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if CreateRequestFromProto(&pb.CreateCollectionRequest{}).Indexes != nil {
		t.Fatal("no indexes on the wire must mean none requested")
	}
}

func TestInfoToProto_CarriesIndexesAndState(t *testing.T) {
	since := time.Date(2026, 9, 25, 12, 0, 0, 0, time.UTC)
	got := InfoToProto(&service.CollectionInfo{
		Name: "users", Database: "db", IDStrategy: "unix_nano", StorageCodec: "json",
		Indexes:    []service.IndexDefinition{{FieldName: "email", Unique: true}},
		State:      service.CollectionStateDropping,
		StateSince: since,
	})
	if got.GetState() != "dropping" || got.GetStateSince() != since.Format(time.RFC3339Nano) {
		t.Fatalf("state not carried: %q %q", got.GetState(), got.GetStateSince())
	}
	if len(got.GetIndexes()) != 1 || got.GetIndexes()[0].GetFieldName() != "email" || !got.GetIndexes()[0].GetUnique() {
		t.Fatalf("indexes not carried: %+v", got.GetIndexes())
	}
	if got.GetStorageCodec() != "json" {
		t.Fatalf("storage codec not carried: %q", got.GetStorageCodec())
	}
	if InfoToProto(&service.CollectionInfo{}).GetStateSince() != "" {
		t.Fatal("an unset state time must not be rendered")
	}
}
