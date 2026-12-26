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

//go:build etcdconformance && etcdconformance_cluster && k8s_1_36

package storage

import (
	"context"
	"slices"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

func newKVRecorder(kv clientv3.KV, _ *storagetesting.KubernetesRecorder) *storagetesting.KVRecorder {
	return storagetesting.NewKVRecorder(kv)
}

// CorruptTransformer is how 1.36 asks for unreadable values.
func (s *store) CorruptTransformer() func() { return s.transformer.swap(corrupt) }

var minorHelpers = slices.Concat(until137Helpers, []helper{
	{"WatchWithUnsafeDelete", func(ctx context.Context, t *testing.T, s *store) {
		setUnsafeDeletion(t, s, true)
		storagetesting.RunTestWatchWithUnsafeDelete(ctx, t, s.unsafeDeletion())
	}},
})
