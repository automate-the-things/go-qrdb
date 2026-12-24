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

//go:build etcdconformance && etcdconformance_cluster && !k8s_1_36 && !k8s_1_37

package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"go.etcd.io/etcd/client/v3/kubernetes"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// minorStore records the store's watch requests and names a deleted object
// from its key.
type minorStore struct {
	watches *storagetesting.WatchRecorder
	reverse storage.ReverseKeyFunc
}

func (m *minorStore) record(client *kubernetes.Client) {
	m.watches = storagetesting.NewWatchRecorder(client.Watcher)
	client.Watcher = m.watches
	m.reverse = storagetesting.PodReverseKeyFunc("/pods", true)
}

func (s *store) open(t *testing.T) storage.Interface {
	t.Helper()
	versioner := storage.APIObjectVersioner{}
	opened, err := etcd3.New(s.client, s.compactor, s.codec, newPod, newPodList, s.minor.reverse, "", "/pods/", pods,
		s.transformer, etcd3.NewDefaultLeaseManagerConfig(), etcd3.NewDefaultDecoder(s.codec, versioner), versioner)
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	return opened
}

var minorHelpers = slices.Concat(from137Helpers, watchDeleteHelpers(), []helper{
	{"DeleteOnce", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestDeleteOnce(ctx, t, s, "", s.codec)
	}},
	{"Get", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestGet(ctx, t, s, s.increaseRV) }},
	{"OptimisticConcurrency", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestOptimisticConcurrency(ctx, t, s, false, s.lists)
	}},
	{"UpdateOnce", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestUpdateOnce(ctx, t, s, "", s.codec)
	}},
	{"WatchMultiKeyTransaction", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchMultiKeyTransaction(ctx, t, s, s.client.Client)
	}},
	{"WatchResync", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchResync(ctx, t, s, false, false, s.compact, nil, nil)
	}},
	{"WatchWithoutPrevKVReverseError", func(ctx context.Context, t *testing.T, s *store) {
		wantErr := errors.New("no name in this key")
		s.minor.reverse = func(string) (string, string, error) { return "", "", wantErr }
		s.Interface = s.open(t)
		storagetesting.RunTestWatchWithoutPrevKVReverseError(ctx, t, s, wantErr)
	}},
})

// watchDeleteHelpers run the delete-event helper for both scopes, with and
// without the previous value asked of the server.
func watchDeleteHelpers() []helper {
	var hs []helper
	for _, namespaced := range []bool{true, false} {
		for _, withoutPrevKV := range []bool{true, false} {
			name := fmt.Sprintf("WatchDeleteEventObjectHaveLatestRV/namespaced=%t,withoutPrevKV=%t", namespaced, withoutPrevKV)
			hs = append(hs, helper{name, func(ctx context.Context, t *testing.T, s *store) {
				s.minor.reverse = storagetesting.PodReverseKeyFunc("/pods", namespaced)
				s.Interface = s.open(t)
				storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, s, namespaced, withoutPrevKV, s.minor.watches)
			}})
		}
	}
	return hs
}
