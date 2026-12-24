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

package compactionpb

import (
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
)

func TestNilStaysNil(t *testing.T) {
	if FromProto(nil) != nil {
		t.Fatal("FromProto(nil) is not nil")
	}
	if ToProto(nil) != nil {
		t.Fatal("ToProto(nil) is not nil")
	}
}

func TestRoundTrip(t *testing.T) {
	for _, p := range []*compaction.Policy{
		{Mode: compaction.Revision, RetainRevisions: 42},
		{Mode: compaction.Period, RetainPeriod: "720h"},
	} {
		got := FromProto(ToProto(p))
		if *got != *p {
			t.Fatalf("round trip of %+v = %+v", p, got)
		}
	}
	c := &pb.DatabaseCompactionConfig{Mode: "period", RetainPeriod: "1h"}
	if back := ToProto(FromProto(c)); back.GetMode() != "period" || back.GetRetainPeriod() != "1h" {
		t.Fatalf("round trip of %v = %v", c, back)
	}
}
