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

//go:build etcdconformance && etcdconformance_cluster

package storage

import (
	"context"
	"slices"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/cacher"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/clock"
)

// helper is one run of an upstream storage helper on a store of its own.
type helper struct {
	name string
	run  func(ctx context.Context, t *testing.T, s *store)
}

// TestStorageHelpers runs every storage helper the minor's API server exports
// against the cluster, one at a time: the helpers count revisions, so nothing
// else may write meanwhile. A helper is never skipped; one that fails is a
// defect of the listener.
func TestStorageHelpers(t *testing.T) {
	for _, h := range slices.Concat(helpers, minorHelpers) {
		t.Run(h.name, func(t *testing.T) {
			h.run(t.Context(), t, newStore(t))
		})
	}
}

// setUnsafeDeletion sets the feature gate the corrupt-object helpers are
// written for: its default differs between minors. The store reads it when it
// opens, so it is opened again.
func setUnsafeDeletion(t *testing.T, s *store, on bool) {
	t.Helper()
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.AllowUnsafeMalformedObjectDeletion, on)
	s.Interface = s.open(t)
}

// helpers are the calls every minor compiles; minorHelpers, in the files
// tagged by minor, are the ones whose signature differs.
var helpers = []helper{
	// First, because it watches from revision 1: the helpers after it compact.
	{"WatchSemantics", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunWatchSemantics(ctx, t, s) }},

	{"ClusterScopedWatch", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestClusterScopedWatch(ctx, t, s) }},
	{"CompactRevision", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestCompactRevision(ctx, t, s, s.increaseRV, s.compact)
	}},
	{"ConditionalDelete", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestConditionalDelete(ctx, t, s) }},
	{"ConsistentList", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestConsistentList(ctx, t, s, s.increaseRV, false, true, false)
	}},
	{"Create", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestCreate(ctx, t, s, s.checkStored)
	}},
	{"CreateWithKeyExist", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestCreateWithKeyExist(ctx, t, s) }},
	{"CreateWithTTL", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestCreateWithTTL(ctx, t, s) }},
	{"DelayedWatchDelivery", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestDelayedWatchDelivery(ctx, t, s)
	}},
	{"DeleteTriggerWatch", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestDeleteTriggerWatch(ctx, t, s) }},
	{"DeleteWithConflict", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestDeleteWithConflict(ctx, t, s) }},
	{"DeleteWithSuggestion", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestDeleteWithSuggestion(ctx, t, s)
	}},
	{"DeleteWithSuggestionAndConflict", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, s)
	}},
	{"DeleteWithSuggestionOfDeletedObject", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, s)
	}},
	{"GetListNonRecursive", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGetListNonRecursive(ctx, t, s.increaseRV, s)
	}},
	{"GetListRecursivePrefix", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGetListRecursivePrefix(ctx, t, s)
	}},
	{"GuaranteedUpdate", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGuaranteedUpdate(ctx, t, s, s.checkStored)
	}},
	{"GuaranteedUpdateChecksStoredData", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGuaranteedUpdateChecksStoredData(ctx, t, s)
	}},
	{"GuaranteedUpdateWithConflict", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, s)
	}},
	{"GuaranteedUpdateWithSuggestionAndConflict", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, s)
	}},
	{"GuaranteedUpdateWithTTL", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestGuaranteedUpdateWithTTL(ctx, t, s)
	}},
	{"KeySchema", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestKeySchema(ctx, t, s) }},
	{"List", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestList(ctx, t, s, s.compact, false, s.lists)
	}},
	{"ListContinuation", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestListContinuation(ctx, t, s, s.checkCalls)
	}},
	{"ListContinuationWithFilter", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestListContinuationWithFilter(ctx, t, s, s.checkCalls)
	}},
	{"ListInconsistentContinuation", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestListInconsistentContinuation(ctx, t, s, s.compact)
	}},
	{"ListPaginationRareObject", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestListPaginationRareObject(ctx, t, s, s.checkCalls)
	}},
	{"ListPaging", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestListPaging(ctx, t, s) }},
	{"ListResourceVersionMatch", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestListResourceVersionMatch(ctx, t, s)
	}},
	{"NamespaceScopedList", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestNamespaceScopedList(ctx, t, s)
	}},
	{"NamespaceScopedWatch", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestNamespaceScopedWatch(ctx, t, s)
	}},
	{"OptionalWatchBookmarksWithCorrectResourceVersion", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestOptionalWatchBookmarksWithCorrectResourceVersion(ctx, t, watchCache(ctx, t, s))
	}},
	{"PreconditionalDeleteWithOnlySuggestionPass", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, s)
	}},
	{"PreconditionalDeleteWithSuggestion", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, s)
	}},
	{"Stats", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestStats(ctx, t, s, s.codec, s.transformer, false)
	}},
	{"StatsWithSize", func(ctx context.Context, t *testing.T, s *store) {
		s.estimateSize(t)
		storagetesting.RunTestStats(ctx, t, s, s.codec, s.transformer, true)
	}},
	{"TransformationFailure", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestTransformationFailure(ctx, t, s)
	}},
	{"UnconditionalDelete", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestUnconditionalDelete(ctx, t, s)
	}},
	{"ValidateDeletionWithOnlySuggestionValid", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, s)
	}},
	{"ValidateDeletionWithSuggestion", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, s)
	}},
	{"Watch", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestWatch(ctx, t, s) }},
	{"WatchContextCancel", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestWatchContextCancel(ctx, t, s) }},
	{"WatchDispatchBookmarkEvents", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, s, false)
	}},
	{"WatchError", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestWatchError(ctx, t, s) }},
	{"WatchFromNonZero", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestWatchFromNonZero(ctx, t, s) }},
	{"WatchFromZero", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchFromZero(ctx, t, s, s.compact)
	}},
	{"WatchInitializationSignal", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunTestWatchInitializationSignal(ctx, t, s)
	}},
	{"WatcherTimeout", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunTestWatcherTimeout(ctx, t, s) }},

	// The exported helpers whose name does not start with RunTest.
	{"OptionalTestProgressNotify", func(ctx context.Context, t *testing.T, s *store) {
		s.requestProgress(ctx)
		storagetesting.RunOptionalTestProgressNotify(ctx, t, s, s.increaseRV)
	}},
	{"SendInitialEventsBackwardCompatibility", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunSendInitialEventsBackwardCompatibility(ctx, t, s)
	}},
	{"WatchErrorIsBlockingFurtherEvents", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunWatchErrorIsBlockingFurtherEvents(ctx, t, s)
	}},
	{"WatchListMatchSingle", func(ctx context.Context, t *testing.T, s *store) { storagetesting.RunWatchListMatchSingle(ctx, t, s) }},
	{"WatchSemanticInitialEventsExtended", func(ctx context.Context, t *testing.T, s *store) {
		storagetesting.RunWatchSemanticInitialEventsExtended(ctx, t, s)
	}},
}

// requestProgress asks for a progress notification on the store's watch stream
// ten times a second, as the watch cache does. Upstream shortens the server's
// own interval instead; the listener's is etcd's default of ten minutes and no
// setting changes it.
func (s *store) requestProgress(ctx context.Context) {
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				_ = s.client.RequestProgress(clientv3.WithRequireLeader(ctx))
			}
		}
	}()
}

// watchCache is the API server's watch cache over s. The bookmark helper is
// written for it: a bare etcd3 store sends no periodic bookmarks.
func watchCache(ctx context.Context, t *testing.T, s *store) storage.Interface {
	t.Helper()
	c, err := cacher.NewCacherFromConfig(cacher.Config{
		Storage:             s.Interface,
		Versioner:           storage.APIObjectVersioner{},
		GroupResource:       pods,
		EventsHistoryWindow: cacher.DefaultEventFreshDuration,
		ResourcePrefix:      "/pods",
		KeyFunc:             func(obj runtime.Object) (string, error) { return storage.NamespaceKeyFunc("/pods", obj) },
		GetAttrsFunc: func(obj runtime.Object) (labels.Set, fields.Set, error) {
			pod := obj.(*example.Pod)
			return pod.Labels, fields.Set{"metadata.name": pod.Name, "metadata.namespace": pod.Namespace, "spec.nodeName": pod.Spec.NodeName}, nil
		},
		NewFunc:     newPod,
		NewListFunc: newPodList,
		Codec:       s.codec,
		Clock:       clock.RealClock{},
	})
	if err != nil {
		t.Fatalf("open the watch cache: %v", err)
	}
	t.Cleanup(c.Stop)
	d := cacher.NewCacheDelegator(c, s.Interface)
	t.Cleanup(d.Stop)
	if err := c.Wait(ctx); err != nil {
		t.Fatalf("the watch cache never became ready: %v", err)
	}
	return d
}
