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

package qrdbv1_test

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoregistry"

	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// TestPermissionOptionIsPublished pins what a .proto outside go-qrdb depends
// on: the import path, the option's full name and its field number. Changing
// any of them breaks every service that imports the file.
func TestPermissionOptionIsPublished(t *testing.T) {
	fd, err := protoregistry.GlobalFiles.FindFileByPath("qrdb/v1/permission.proto")
	if err != nil {
		t.Fatalf("qrdb/v1/permission.proto is not registered: %v", err)
	}
	if fd != qrdbv1.File_qrdb_v1_permission_proto {
		t.Fatal("the registered file is not this package's")
	}
	xd := qrdbv1.E_Permission.TypeDescriptor()
	if xd.FullName() != "qrdb.v1.permission" || xd.Number() != 51000 {
		t.Fatalf("option = %s #%d, want qrdb.v1.permission #51000", xd.FullName(), xd.Number())
	}
	if got := xd.ContainingMessage().FullName(); got != "google.protobuf.MethodOptions" {
		t.Fatalf("option extends %s, want google.protobuf.MethodOptions", got)
	}
}

// TestExcludeOptionIsPublished pins the exclude option's full name, field
// number and value fields the same way.
func TestExcludeOptionIsPublished(t *testing.T) {
	xd := qrdbv1.E_Exclude.TypeDescriptor()
	if xd.FullName() != "qrdb.v1.exclude" || xd.Number() != 51001 {
		t.Fatalf("option = %s #%d, want qrdb.v1.exclude #51001", xd.FullName(), xd.Number())
	}
	if got := xd.ContainingMessage().FullName(); got != "google.protobuf.MethodOptions" {
		t.Fatalf("option extends %s, want google.protobuf.MethodOptions", got)
	}
	fields := xd.Message().Fields()
	if f := fields.ByName("transports"); f == nil || f.Number() != 1 || !f.IsList() {
		t.Errorf("transports = %v, want a repeated field #1", f)
	}
	if f := fields.ByName("reason"); f == nil || f.Number() != 2 {
		t.Errorf("reason = %v, want field #2", f)
	}
}
