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

package clusterkeys_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// readCountingBody records every read of a request body.
type readCountingBody struct{ reads int }

func (b *readCountingBody) Read([]byte) (int, error) { b.reads++; return 0, io.EOF }
func (b *readCountingBody) Close() error             { return nil }

// TestHandler_WireHeaderUnspokenRefusedBeforeBody proves SPEC row
// rolling-upgrades clause (2) on the key-delivery channel (ruling 1888): a
// delivery whose request header names no key-delivery wire version this node
// speaks, or none, is refused by the real handler with 426 naming this
// node's versions and release, without one read of the envelope body, even
// though the connection negotiated a key-delivery ALPN identifier.
func TestHandler_WireHeaderUnspokenRefusedBeforeBody(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower-node-1")
	leader := newTestNodeCert(t, ca, "cluster.local", "leader-node-1")
	recv := newMinimalReceiver(t, follower, ca.pool, nil)

	for _, header := range []string{"", "qrdb-keydelivery/0-test", " , qrdb-keydelivery/0-test"} {
		t.Run("header="+header, func(t *testing.T) {
			body := &readCountingBody{}
			req := httptest.NewRequest(http.MethodPost, "/v1/cluster/keydelivery", body)
			req.TLS = &tls.ConnectionState{NegotiatedProtocol: keydelivery.ProtocolV1, PeerCertificates: []*x509.Certificate{leader.cert}}
			if header != "" {
				req.Header.Set(keydelivery.HeaderWireVersions, header)
			}
			rec := httptest.NewRecorder()
			recv.Handler()(rec, req)

			if rec.Code != http.StatusUpgradeRequired {
				t.Fatalf("status = %d (%s), want 426", rec.Code, rec.Body.String())
			}
			if body.reads != 0 {
				t.Fatalf("handler read the body %d times before refusing the wire version", body.reads)
			}
			var got struct {
				Protocols      []string `json:"protocols"`
				ReleaseVersion string   `json:"release_version"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("refusal body %q: %v", rec.Body.String(), err)
			}
			if !slices.Equal(got.Protocols, keydelivery.Protocols) || got.ReleaseVersion != release.Version() {
				t.Fatalf("refusal = %+v, want protocols %q and release %q", got, keydelivery.Protocols, release.Version())
			}
		})
	}
}

// TestHandler_WireHeaderSharedVersionProceeds: a header naming a newer
// version first and this node's after it (an N+1 sender seen from N) passes
// the header check, and the request reaches envelope decoding.
func TestHandler_WireHeaderSharedVersionProceeds(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower-node-1")
	leader := newTestNodeCert(t, ca, "cluster.local", "leader-node-1")
	recv := newMinimalReceiver(t, follower, ca.pool, nil)

	body := &readCountingBody{}
	req := httptest.NewRequest(http.MethodPost, "/v1/cluster/keydelivery", body)
	req.TLS = &tls.ConnectionState{NegotiatedProtocol: keydelivery.ProtocolV1, PeerCertificates: []*x509.Certificate{leader.cert}}
	req.Header.Set(keydelivery.HeaderWireVersions, "qrdb-keydelivery/99-next, "+keydelivery.HeaderValue())
	rec := httptest.NewRecorder()
	recv.Handler()(rec, req)

	if rec.Code != http.StatusBadRequest || body.reads == 0 {
		t.Fatalf("status = %d, body reads = %d; want the empty body read and refused as malformed (400)", rec.Code, body.reads)
	}
}

// TestSpeaksHeader pins the header parsing: the sender's list in order,
// accepted when any entry is one of keydelivery.Protocols.
func TestSpeaksHeader(t *testing.T) {
	for _, tc := range []struct {
		value   string
		offered []string
		ok      bool
	}{
		{"", nil, false},
		{keydelivery.HeaderValue(), keydelivery.Protocols, true},
		{"qrdb-keydelivery/2, qrdb-keydelivery/1", []string{"qrdb-keydelivery/2", "qrdb-keydelivery/1"}, true},
		{"qrdb-keydelivery/0-test", []string{"qrdb-keydelivery/0-test"}, false},
	} {
		offered, ok := keydelivery.SpeaksHeader(tc.value)
		if ok != tc.ok || !slices.Equal(offered, tc.offered) {
			t.Errorf("SpeaksHeader(%q) = %q, %v; want %q, %v", tc.value, offered, ok, tc.offered, tc.ok)
		}
	}
}
