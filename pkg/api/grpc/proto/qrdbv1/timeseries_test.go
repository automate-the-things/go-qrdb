// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package qrdbv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	permissionpb "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// methodPermission returns md's (qrdb.v1.permission) option, "" when absent.
func methodPermission(t *testing.T, md protoreflect.MethodDescriptor) string {
	t.Helper()
	perm, ok := proto.GetExtension(md.Options(), permissionpb.E_Permission).(string)
	if !ok {
		t.Fatalf("%s: the permission option is not a string", md.FullName())
	}
	return perm
}

// TestTimeSeriesService_MatchesQRDBServiceTSMethods pins that
// TimeSeriesService declares exactly its ten methods, and that each has the
// permission, the messages and the streaming mode of its TS rpc in
// QRDBService: the same call admits the same caller through either service.
func TestTimeSeriesService_MatchesQRDBServiceTSMethods(t *testing.T) {
	want := map[protoreflect.Name]string{
		"Write":        "timeseries:write",
		"WriteBatch":   "timeseries:write_batch",
		"Query":        "timeseries:query",
		"Aggregate":    "timeseries:aggregate",
		"WritePoint":   "timeseries:write_point",
		"RichQuery":    "timeseries:rich_query",
		"DeleteSeries": "timeseries:delete_series",
		"GetRetention": "timeseries:get_retention",
		"SetRetention": "timeseries:set_retention",
		"ListMetrics":  "timeseries:list_metrics",
	}

	svc := pb.File_pkg_api_grpc_proto_qrdbv1_timeseries_proto.Services().ByName("TimeSeriesService")
	if svc == nil {
		t.Fatal("timeseries.proto declares no TimeSeriesService")
	}
	if got := svc.FullName(); got != "qrdb.v1.TimeSeriesService" {
		t.Fatalf("service name = %s, want qrdb.v1.TimeSeriesService", got)
	}
	if got := svc.Methods().Len(); got != len(want) {
		t.Errorf("TimeSeriesService has %d methods, want %d", got, len(want))
	}

	builtin := pb.File_pkg_api_grpc_proto_qrdbv1_qrdb_proto.Services().ByName("QRDBService")
	if builtin == nil {
		t.Fatal("qrdb.proto declares no QRDBService")
	}

	for name, perm := range want {
		t.Run(string(name), func(t *testing.T) {
			got := svc.Methods().ByName(name)
			if got == nil {
				t.Fatalf("TimeSeriesService has no method %s", name)
			}
			ts := builtin.Methods().ByName("TS" + name)
			if ts == nil {
				t.Fatalf("QRDBService has no method TS%s", name)
			}
			if p := methodPermission(t, got); p != perm {
				t.Errorf("permission = %q, want %q", p, perm)
			}
			if p := methodPermission(t, ts); p != perm {
				t.Errorf("QRDBService.TS%s permission = %q, want %q", name, p, perm)
			}
			if got.Input().FullName() != ts.Input().FullName() || got.Output().FullName() != ts.Output().FullName() {
				t.Errorf("messages = %s -> %s, want %s -> %s",
					got.Input().FullName(), got.Output().FullName(), ts.Input().FullName(), ts.Output().FullName())
			}
			if got.IsStreamingClient() != ts.IsStreamingClient() || got.IsStreamingServer() != ts.IsStreamingServer() {
				t.Errorf("streaming mode differs from QRDBService.TS%s", name)
			}
		})
	}
}
