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
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordingMoverMVCCService counts every MovePrefix call, before any
// validation, so a test can prove the handler never reached the mover.
type recordingMoverMVCCService struct {
	mockMVCCService
	calls int
}

func (m *recordingMoverMVCCService) MovePrefix(_ context.Context, _ *service.MovePrefixRequest) (int64, error) {
	m.calls++
	return 1, nil
}

// TestMovePrefix_UnknownCompareEnumRefused proves an unknown compare target
// or result is refused InvalidArgument before the mover runs: an unchecked
// map lookup would turn it into CompareVersion/CompareEqual (go-qrdb#926).
func TestMovePrefix_UnknownCompareEnumRefused(t *testing.T) {
	cases := map[string]*pb.Compare{
		"target": {Key: []byte("db/meta"), Target: pb.CompareTarget(99), Result: pb.CompareResult_COMPARE_EQUAL},
		"result": {Key: []byte("db/meta"), Target: pb.CompareTarget_COMPARE_MOD_REVISION, Result: pb.CompareResult(99), TargetUnion: &pb.Compare_ModRevision{ModRevision: 7}},
	}
	for name, cmp := range cases {
		t.Run(name, func(t *testing.T) {
			svc := &recordingMoverMVCCService{}
			client, cleanup := startTestServerFull(t, WithMVCC(svc))
			defer cleanup()

			_, err := client.MovePrefix(context.Background(), &pb.MovePrefixRequest{
				Src: []byte("db/stage/"), Dst: []byte("db/pages/"),
				Compares: []*pb.Compare{cmp},
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
			if svc.calls != 0 {
				t.Fatalf("mover called %d times, want 0", svc.calls)
			}
		})
	}
}
