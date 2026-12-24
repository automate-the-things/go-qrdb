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

//go:build etcdconformance && etcdconformance_cluster && (k8s_1_36 || k8s_1_37)

package storage

import (
	"context"
	"testing"

	"go.etcd.io/etcd/client/v3/kubernetes"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// minorStore is what the minor's store has beyond the common one: nothing.
type minorStore struct{}

func (minorStore) record(*kubernetes.Client) {}

func (s *store) open(t *testing.T) storage.Interface {
	t.Helper()
	versioner := storage.APIObjectVersioner{}
	opened, err := etcd3.New(s.client, s.compactor, s.codec, newPod, newPodList, "", "/pods/", pods,
		s.transformer, etcd3.NewDefaultLeaseManagerConfig(), etcd3.NewDefaultDecoder(s.codec, versioner), versioner)
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	return opened
}

var until137Helpers = []helper{
	{"Get", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestGet(ctx, t, s) }},
	{"WatchDeleteEventObjectHaveLatestRV", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, s)
	}},
}
