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

package quic

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordingMoverMVCCKVService counts every MovePrefix call, before any
// validation, so a test can prove the handler never reached the mover.
type recordingMoverMVCCKVService struct {
	mockMVCCKVService
	calls int
}

func (m *recordingMoverMVCCKVService) MovePrefix(_ context.Context, _ *service.MovePrefixRequest) (int64, error) {
	m.calls++
	return 1, nil
}

// TestHandleMovePrefix_UnknownCompareEnumRefused proves an unknown compare
// target or result is refused InvalidArgument before the mover runs
// (go-qrdb#926).
func TestHandleMovePrefix_UnknownCompareEnumRefused(t *testing.T) {
	cases := map[string]*pb.Compare{
		"target": {Key: []byte("db/meta"), Target: pb.CompareTarget(99), Result: pb.CompareResult_COMPARE_EQUAL},
		"result": {Key: []byte("db/meta"), Target: pb.CompareTarget_COMPARE_MOD_REVISION, Result: pb.CompareResult(99), TargetUnion: &pb.Compare_ModRevision{ModRevision: 7}},
	}
	for name, cmp := range cases {
		t.Run(name, func(t *testing.T) {
			mover := &recordingMoverMVCCKVService{}
			srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithMVCC(mover))
			_, err := srv.handleMovePrefix(context.Background(), movePrefixPayload(t, &pb.MovePrefixRequest{
				Src: []byte("db/stage/"), Dst: []byte("db/pages/"),
				Compares: []*pb.Compare{cmp},
			}))
			if errclass.Classify(err) != errclass.InvalidArgument {
				t.Fatalf("err = %v (class %v), want InvalidArgument", err, errclass.Classify(err))
			}
			if mover.calls != 0 {
				t.Fatalf("mover called %d times, want 0", mover.calls)
			}
		})
	}
}
