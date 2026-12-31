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

package pluginv1_test

import (
	"os"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// TestDescriptorSet_MatchesGeneratedCode holds the published descriptor set to
// the .proto the Go code was generated from. It also proves the set stands
// alone: a plugin in a language with no protoc loads it with nothing else.
func TestDescriptorSet_MatchesGeneratedCode(t *testing.T) {
	raw, err := os.ReadFile("plugin.binpb")
	if err != nil {
		t.Fatal(err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(raw, &set); err != nil {
		t.Fatal(err)
	}
	files, err := protodesc.NewFiles(&set)
	if err != nil {
		t.Fatalf("the set does not hold every import: %v", err)
	}
	fd, err := files.FindFileByPath("plugin/v1/plugin.proto")
	if err != nil {
		t.Fatal(err)
	}
	got := protodesc.ToFileDescriptorProto(fd)
	want := protodesc.ToFileDescriptorProto(pluginv1.File_plugin_v1_plugin_proto)
	if !proto.Equal(got, want) {
		t.Fatal("plugin.binpb and plugin.pb.go come from different versions of plugin.proto; run `make proto`")
	}
}
