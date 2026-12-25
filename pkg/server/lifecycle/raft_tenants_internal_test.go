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

package lifecycle

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestComposeKeySender_RefusedTLSConfigurationDoesNotSend: an identity that
// can sign but holds no certificate would present nothing to a peer, so the
// sender is off and the warning names the reason. The receiver refuses such an
// identity first in ComposeRaftTenantCluster, so only a direct call meets it.
func TestComposeKeySender_RefusedTLSConfigurationDoesNotSend(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	sender := composeKeySender(RaftTenantClusterConfig{
		Services:   &Node{},
		RaftAddr:   "127.0.0.1:63001",
		CACertPool: x509.NewCertPool(),
		Identity:   &tls.Certificate{PrivateKey: key},
	}, slog.New(slog.NewTextHandler(&logs, nil)))
	if sender != nil {
		t.Fatal("composed a sender whose identity holds no certificate")
	}
	got := logs.String()
	for _, want := range []string{"level=WARN", "sender TLS configuration refused", "holds no certificate"} {
		if !strings.Contains(got, want) {
			t.Errorf("logs = %q; want them to contain %q", got, want)
		}
	}
}

// TestCheckNodeDecrypter_CertificateKeyWithoutAKEM: peers cannot seal to a
// certificate whose key agrees no keys, so no decrypter fits it.
func TestCheckNodeDecrypter_CertificateKeyWithoutAKEM(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := keydelivery.PrivateKeyFor(keydelivery.KEMP256, key)
	if err != nil {
		t.Fatal(err)
	}
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	err = checkNodeDecrypter(dec, &x509.Certificate{PublicKey: pub})
	var identity *NodeIdentityError
	var unsupported *keydelivery.UnsupportedRecipientKeyError
	if !errors.As(err, &identity) || !errors.As(err, &unsupported) {
		t.Fatalf("checkNodeDecrypter = %v; want a NodeIdentityError over an UnsupportedRecipientKeyError", err)
	}
}

// TestServingSetPlacementRequired: a host that gates features refuses a
// placement policy until its cluster has activated the feature; one that gates
// nothing has no check.
func TestServingSetPlacementRequired(t *testing.T) {
	var ungated struct{ service.Host }
	if servingSetPlacementRequired(ungated) != nil {
		t.Error("a host that gates nothing has an activation check")
	}
	host := gatedHost{enabled: map[feature.Feature]bool{}}
	required := servingSetPlacementRequired(host)
	var inactive *feature.NotActiveError
	if err := required(); !errors.As(err, &inactive) || inactive.Feature != featuregate.ServingSetPlacement {
		t.Fatalf("before activation = %v; want NotActiveError for %v", err, featuregate.ServingSetPlacement)
	}
	host.enabled[featuregate.ServingSetPlacement] = true
	if err := required(); err != nil {
		t.Fatalf("after activation = %v; want nil", err)
	}
}

// scriptedWatch is a watch service and its one watcher: the test sends the
// responses, and closed is closed when the consumer releases the watcher.
type scriptedWatch struct {
	service.WatchServicer
	watch.Watcher
	err    error
	events chan watch.WatchResponse
	closed chan struct{}
}

func newScriptedWatch() *scriptedWatch {
	return &scriptedWatch{events: make(chan watch.WatchResponse), closed: make(chan struct{})}
}

func (w *scriptedWatch) WatchPrefix(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	return w, w.err
}

func (w *scriptedWatch) Events() <-chan watch.WatchResponse { return w.events }

func (w *scriptedWatch) Close() error {
	close(w.closed)
	return nil
}

func (w *scriptedWatch) send(t *testing.T, resp watch.WatchResponse) {
	t.Helper()
	select {
	case w.events <- resp:
	case <-time.After(10 * time.Second):
		t.Fatal("the feed does not read its watcher")
	}
}

func (w *scriptedWatch) awaitClosed(t *testing.T) {
	t.Helper()
	select {
	case <-w.closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the feed did not release its watcher")
	}
}

func TestPlacementKV_WatchReportsARefusedWatch(t *testing.T) {
	w := newScriptedWatch()
	w.err = errors.New("no more watchers")
	if ch, err := newPlacementKV(nil, nil, w).Watch(t.Context(), placement.PlacementPrefix); !errors.Is(err, w.err) || ch != nil {
		t.Fatalf("Watch = %v, %v; want the watch service's error", ch, err)
	}
}

// TestPlacementKV_CanceledWatchEndsTheFeed: an event without a key is skipped,
// and a watch the hub cancels closes the feed, so its consumer re-subscribes.
func TestPlacementKV_CanceledWatchEndsTheFeed(t *testing.T) {
	w := newScriptedWatch()
	ch, err := newPlacementKV(nil, nil, w).Watch(t.Context(), placement.PlacementPrefix)
	if err != nil {
		t.Fatal(err)
	}
	w.send(t, watch.WatchResponse{Events: []*watch.Event{
		{Type: watch.EventPut},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("k"), Value: []byte("v")}},
	}})
	if ev := <-ch; ev.Key != "k" || string(ev.Value) != "v" || ev.Deleted {
		t.Fatalf("event = %+v; want the put of k", ev)
	}
	w.send(t, watch.WatchResponse{Canceled: true})
	w.awaitClosed(t)
	if ev, ok := <-ch; ok {
		t.Fatalf("event %+v after the watch was canceled", ev)
	}
}

// TestPlacementKV_EndedContextReleasesABlockedFeed: a consumer that ends its
// context without reading a pending event leaks neither feed nor watcher.
func TestPlacementKV_EndedContextReleasesABlockedFeed(t *testing.T) {
	w := newScriptedWatch()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := newPlacementKV(nil, nil, w).Watch(ctx, placement.PlacementPrefix); err != nil {
		t.Fatal(err)
	}
	w.send(t, watch.WatchResponse{Events: []*watch.Event{{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("k")}}}})
	cancel()
	w.awaitClosed(t)
}

// faultyStorage is a store of keys, each with a nil value, whose List, Get
// and Set fail with the error set for them.
type faultyStorage struct {
	storage.Storage
	keys                    [][]byte
	listErr, getErr, setErr error
}

func (s faultyStorage) List([]byte) ([][]byte, error) { return s.keys, s.listErr }
func (s faultyStorage) Get([]byte) ([]byte, error)    { return nil, s.getErr }
func (s faultyStorage) Set([]byte, []byte) error      { return s.setErr }

// TestEncodeMemHome_StorageFailures: a home that cannot be read whole is not
// kept in part, and a key deleted since the listing is left out.
func TestEncodeMemHome_StorageFailures(t *testing.T) {
	broken := errors.New("storage failed")
	keys := [][]byte{[]byte("k")}
	for name, stg := range map[string]faultyStorage{
		"List": {listErr: broken},
		"Get":  {keys: keys, getErr: broken},
	} {
		if got, err := encodeMemHome(stg); !errors.Is(err, broken) || got != nil {
			t.Errorf("%s fails: encodeMemHome = %v, %v; want the storage error alone", name, got, err)
		}
	}
	got, err := encodeMemHome(faultyStorage{keys: keys})
	if err != nil || !bytes.Equal(got, []byte{memHomeFormat}) {
		t.Errorf("a deleted key: encodeMemHome = %v, %v; want no record", got, err)
	}
}

func TestRestoreMemHome_Refusals(t *testing.T) {
	broken := errors.New("storage failed")
	for name, tc := range map[string]struct {
		plain []byte
		want  error
	}{
		"another format":          {plain: []byte{memHomeFormat + 1}, want: errMemHomeCorrupt},
		"a key cut short":         {plain: []byte{memHomeFormat, 5, 'k'}, want: errMemHomeCorrupt},
		"a key without a value":   {plain: []byte{memHomeFormat, 1, 'k'}, want: errMemHomeCorrupt},
		"a store refusing writes": {plain: []byte{memHomeFormat, 1, 'k', 1, 'v'}, want: broken},
	} {
		if err := restoreMemHome(faultyStorage{setErr: broken}, tc.plain); !errors.Is(err, tc.want) {
			t.Errorf("%s: restoreMemHome = %v; want %v", name, err, tc.want)
		}
	}
}
