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

//go:build etcdconformance && etcdconformance_cluster && !k8s_1_36

package storage

import (
	"context"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value"
)

func newKVRecorder(kv clientv3.KV, lists *storagetesting.KubernetesRecorder) *storagetesting.KVRecorder {
	return storagetesting.NewKVRecorder(kv, lists)
}

// UpdateTransformer is how the helpers from 1.37 on ask for values that fail
// to read.
func (s *store) UpdateTransformer(modify storagetesting.TransformerModifier) func() {
	return s.transformer.swap(modify)
}

// corruptErr is the error a corrupt object reads as.
func corruptErr() error {
	_, _, err := corrupt(nil).TransformFromStorage(context.Background(), nil, value.DefaultContext(nil))
	return err
}

// setFailing makes every value unreadable, or readable again.
func (s *store) setFailing() func(bool) {
	restore := func() {}
	return func(failing bool) {
		restore()
		restore = func() {}
		if failing {
			restore = s.transformer.swap(corrupt)
		}
	}
}

var from137Helpers = []helper{
	{"DeleteExpectedTransformOrDecodeError", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestDeleteExpectedTransformOrDecodeError(ctx, t, s, s.setFailing())
	}},
	{"DeleteWithConflictAndMissingExpectedTransformOrDecodeError", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestDeleteWithConflictAndMissingExpectedTransformOrDecodeError(ctx, t, s, s.setFailing())
	}},
	{"DeleteWithSuggestionAndMissingExpectedTransformOrDecodeError", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError(ctx, t, s)
	}},
	{"GetListWithErrorAggregation", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestGetListWithErrorAggregation(ctx, t, s.unsafeDeletion(), corruptErr())
	}},
	{"GetListWithoutErrorAggregation", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, false)
		storagetesting.RunTestGetListWithoutErrorAggregation(ctx, t, s, corruptErr())
	}},
	{"WatchWithUnsafeDelete", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestWatchWithUnsafeDelete(ctx, t, s.unsafeDeletion(), corruptErr())
	}},
}
