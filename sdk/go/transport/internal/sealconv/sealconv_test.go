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

package sealconv

import (
	"reflect"
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestFromProto(t *testing.T) {
	if got := FromProto(nil); *got != (transport.ClusterSeal{}) {
		t.Fatalf("nil = %+v", *got)
	}
	in := &pb.ClusterSealState{Active: true, Sealed: true, Epoch: 7, Principal: "ops",
		PrincipalTenant: "system", Node: "192.0.2.1:5000", At: "2026-10-01T12:00:00Z", Local: "held"}
	want := transport.ClusterSeal{Active: true, Sealed: true, Epoch: 7, Principal: "ops",
		PrincipalTenant: "system", Node: "192.0.2.1:5000", At: "2026-10-01T12:00:00Z", Local: "held"}
	if got := FromProto(in); *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
}

func TestFromReport(t *testing.T) {
	if got := FromReport(nil); *got != (transport.ClusterSeal{}) {
		t.Fatalf("nil = %+v", *got)
	}
	if got := FromReport(&clusterseal.Report{}); got.At != "" {
		t.Fatalf("a zero time rendered %q", got.At)
	}
	at := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	got := FromReport(&clusterseal.Report{Active: true, Sealed: true, Epoch: 3, Principal: "alice",
		PrincipalTenant: "acme", Node: "192.0.2.2:5000", At: at, Local: clusterseal.LocalSealed})
	want := transport.ClusterSeal{Active: true, Sealed: true, Epoch: 3, Principal: "alice",
		PrincipalTenant: "acme", Node: "192.0.2.2:5000", At: "2026-10-01T12:00:00Z", Local: "sealed"}
	if *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
}

// wantMigration is the transport form of the migration both converters below
// are fed.
var wantMigration = &transport.ClusterMigration{
	Target: "passphrase", Generation: 2, Acked: 1, Total: 2,
	Nodes: []transport.ClusterMigrationNode{
		{NodeID: "n2", Step: "serving", Phase: "complete"},
		{NodeID: "n1", Step: "recycling", Phase: "failed", Attempts: 3, Detail: "credential missing"},
	},
}

func TestMigrationFromProto(t *testing.T) {
	if got := MigrationFromProto(nil); got != nil {
		t.Fatalf("nil = %+v, want nil: no migration in progress", got)
	}
	if got := MigrationFromProto(&pb.ClusterMigrationState{Unconfirmed: true}); !got.Unconfirmed || got.Nodes != nil {
		t.Fatalf("unconfirmed = %+v", got)
	}
	got := MigrationFromProto(&pb.ClusterMigrationState{
		Target: "passphrase", Generation: 2, Acked: 1, Total: 2,
		Nodes: []*pb.ClusterMigrationNode{
			{NodeId: "n2", Step: "serving", Phase: "complete"},
			{NodeId: "n1", Step: "recycling", Phase: "failed", Attempts: 3, Detail: "credential missing"},
		},
	})
	if !reflect.DeepEqual(got, wantMigration) {
		t.Fatalf("got %+v, want %+v", got, wantMigration)
	}
}

func TestMigrationFromReport(t *testing.T) {
	if got := MigrationFromReport(nil); got != nil {
		t.Fatalf("nil = %+v, want nil: no migration in progress", got)
	}
	if got := MigrationFromReport(&clustermig.Report{Unconfirmed: true}); !got.Unconfirmed || got.Nodes != nil {
		t.Fatalf("unconfirmed = %+v", got)
	}
	got := MigrationFromReport(&clustermig.Report{
		Target: seal.StrategyPassphrase, Generation: 2, Acked: 1, Total: 2,
		Nodes: []clustermig.NodeReport{
			{NodeID: "n2", Step: clustermig.StepServing, Phase: seal.PhaseComplete},
			{NodeID: "n1", Step: clustermig.StepRecycling, Phase: seal.PhaseFailed, Attempts: 3, Detail: "credential missing"},
		},
	})
	if !reflect.DeepEqual(got, wantMigration) {
		t.Fatalf("got %+v, want %+v", got, wantMigration)
	}
}
