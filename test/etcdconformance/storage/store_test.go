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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"k8s.io/apimachinery/pkg/api/apitesting"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/utils/clock"
)

// valuePrefix is what the store's transformer puts before every value.
const valuePrefix = "test!"

var pods = schema.GroupResource{Resource: "pods"}

func newPod() runtime.Object     { return &example.Pod{} }
func newPodList() runtime.Object { return &example.PodList{} }

// store is one etcd3 store of the minor under test, over an upstream client
// of its own, with what the helpers ask of it besides storage.Interface.
type store struct {
	storage.Interface
	client      *kubernetes.Client
	lists       *storagetesting.KubernetesRecorder
	reads       *storagetesting.KVRecorder
	transformer *transformer
	codec       runtime.Codec
	compactor   etcd3.Compactor
	minor       minorStore
}

// newStore dials the cluster the environment describes, empties it, and opens
// a store on it. One helper runs at a time: the helpers count revisions.
func newStore(t *testing.T) *store {
	t.Helper()
	client := dial(t)
	wipe(t, client)
	t.Cleanup(func() { wipe(t, client) })

	scheme := runtime.NewScheme()
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
	s := &store{
		client:      client,
		lists:       storagetesting.NewKubernetesRecorder(client.Kubernetes),
		transformer: newTransformer(),
		codec:       apitesting.TestCodec(serializer.NewCodecFactory(scheme), examplev1.SchemeGroupVersion),
	}
	client.Kubernetes = s.lists
	s.reads = newKVRecorder(client.KV, s.lists)
	client.KV = s.reads
	s.minor.record(client)

	// On a client of its own, so that its reads are not counted as the store's.
	compactor := etcd3.NewCompactor(dial(t).Client, 0, clock.RealClock{}, func() {})
	t.Cleanup(compactor.Stop)
	s.compactor = compactor
	s.Interface = s.open(t)
	return s
}

// dial is an upstream client of every node, on mutual TLS, from the
// environment `make etcd-conformance-up` writes.
func dial(t *testing.T) *kubernetes.Client {
	t.Helper()
	env := func(name string) string {
		v := os.Getenv("ETCD_CONFORMANCE_" + name)
		if v == "" {
			t.Fatalf("the cluster is not described: ETCD_CONFORMANCE_%s unset (make etcd-conformance-up writes it)", name)
		}
		return v
	}
	ca, err := os.ReadFile(env("CA"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("ETCD_CONFORMANCE_CA holds no PEM certificate")
	}
	cert, err := tls.LoadX509KeyPair(env("CERT"), env("KEY"))
	if err != nil {
		t.Fatal(err)
	}
	tc := &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	client, err := kubernetes.New(clientv3.Config{
		Endpoints:   strings.Split(env("ENDPOINTS"), ","),
		DialTimeout: 5 * time.Second,
		TLS:         tc,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(tc))},
	})
	if err != nil {
		t.Fatalf("dial the cluster: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// wipe deletes every key the helpers write.
func wipe(t *testing.T, client *kubernetes.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := client.Delete(ctx, "/", clientv3.WithPrefix()); err != nil {
		t.Fatalf("empty the database: %v", err)
	}
}

// unsafeDeletion is the store as the API server opens it with
// AllowUnsafeMalformedObjectDeletion on.
func (s *store) unsafeDeletion() *store {
	c := *s
	c.Interface = etcd3.NewStoreWithUnsafeCorruptObjectDeletion(s.Interface, pods)
	return &c
}

// UnderlyingStorage is asked for from 1.38 on.
func (s *store) UnderlyingStorage() storage.Interface { return s.Interface }

func (s *store) UpdatePrefixTransformer(modify storagetesting.PrefixTransformerModifier) func() {
	return s.transformer.swap(func(v value.Transformer) value.Transformer {
		p := *v.(*storagetesting.PrefixTransformer)
		return modify(&p)
	})
}

func (s *store) increaseRV(ctx context.Context, t *testing.T) int64 {
	t.Helper()
	resp, err := s.client.KV.Put(ctx, "/increaseRV", "ok")
	if err != nil {
		t.Fatalf("increase the revision: %v", err)
	}
	return resp.Header.Revision
}

// compact compacts at resourceVersion as the API server's compactor does, and
// waits until the store's compactor has seen it.
func (s *store) compact(ctx context.Context, t *testing.T, resourceVersion string) {
	t.Helper()
	rev, err := strconv.ParseInt(resourceVersion, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	version, compacted := int64(0), int64(-1)
	for try := 0; compacted != rev; try++ {
		if try == 10 {
			t.Fatalf("compact at %d: another client keeps winning (at %d)", rev, compacted)
		}
		if version, _, compacted, err = etcd3.Compact(ctx, s.client.Client, version, rev); err != nil {
			t.Fatalf("compact at %d: %v", rev, err)
		}
	}
	if !utilfeature.DefaultFeatureGate.Enabled(features.ListFromCacheSnapshot) {
		return
	}
	for deadline := time.Now().Add(30 * time.Second); s.compactor.CompactRevision() != rev; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the compactor watches revision %d, want %d", s.compactor.CompactRevision(), rev)
		}
	}
}

// checkStored holds the stored object to having no resource version and no
// self link.
func (s *store) checkStored(ctx context.Context, t *testing.T, key string) {
	t.Helper()
	resp, err := s.client.KV.Get(ctx, key)
	if err != nil || len(resp.Kvs) != 1 {
		t.Fatalf("get %s = %v, %v, want one key", key, resp, err)
	}
	data, ok := strings.CutPrefix(string(resp.Kvs[0].Value), valuePrefix)
	if !ok {
		t.Fatalf("the value of %s was not stored through the transformer", key)
	}
	obj, err := runtime.Decode(s.codec, []byte(data))
	if err != nil {
		t.Fatalf("decode %s: %v", key, err)
	}
	if pod := obj.(*example.Pod); pod.ResourceVersion != "" || pod.SelfLink != "" {
		t.Errorf("%s is stored with resource version %q and self link %q, want neither", key, pod.ResourceVersion, pod.SelfLink)
	}
}

// checkCalls holds a paged list to reading each object once, with a page that
// doubles up to 10000 from one request to the next.
func (s *store) checkCalls(t *testing.T, pageSize, processed uint64) {
	t.Helper()
	if got := s.transformer.prefix().GetReadsAndReset(); got != processed {
		t.Errorf("the list transformed %d objects, want %d", got, processed)
	}
	calls := uint64(1)
	if pageSize != 0 {
		limit := pageSize
		for sum := uint64(1); sum < processed; calls++ {
			limit = min(limit*2, 10000)
			sum += limit
		}
	}
	if got := s.reads.GetReadsAndReset(); got != calls {
		t.Errorf("the list made %d range requests, want %d", got, calls)
	}
}

// estimateSize turns resource size estimation on.
func (s *store) estimateSize(t *testing.T) {
	t.Helper()
	err := s.EnableResourceSizeEstimation(func(ctx context.Context) ([]string, error) {
		resp, err := s.client.KV.Get(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
		if err != nil {
			return nil, err
		}
		keys := make([]string, 0, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			keys = append(keys, string(kv.Key))
		}
		return keys, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// transformer is a value.Transformer whose implementation a helper replaces
// while the store is open.
type transformer struct {
	current atomic.Pointer[value.Transformer]
}

func newTransformer() *transformer {
	tr := &transformer{}
	var v value.Transformer = storagetesting.NewPrefixTransformer([]byte(valuePrefix), false)
	tr.current.Store(&v)
	return tr
}

func (tr *transformer) prefix() *storagetesting.PrefixTransformer {
	return (*tr.current.Load()).(*storagetesting.PrefixTransformer)
}

// swap installs what modify makes of the current implementation and returns
// the function that puts the current one back.
func (tr *transformer) swap(modify func(value.Transformer) value.Transformer) func() {
	old := tr.current.Load()
	next := modify(*old)
	tr.current.Store(&next)
	return func() { tr.current.Store(old) }
}

func (tr *transformer) TransformFromStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, bool, error) {
	return (*tr.current.Load()).TransformFromStorage(ctx, data, dataCtx)
}

func (tr *transformer) TransformToStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, error) {
	return (*tr.current.Load()).TransformToStorage(ctx, data, dataCtx)
}

// corrupt is a transformer that reads every stored value as a corrupt object.
func corrupt(v value.Transformer) value.Transformer {
	return etcd3.WithCorruptObjErrorHandlingTransformer(unreadable{v})
}

type unreadable struct{ value.Transformer }

func (unreadable) TransformFromStorage(context.Context, []byte, value.Context) ([]byte, bool, error) {
	return nil, false, errors.New("bits flipped")
}
