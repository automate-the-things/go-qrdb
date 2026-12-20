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
