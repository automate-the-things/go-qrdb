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
	"crypto"
	"crypto/tls"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

// TestQUICOnBehalf_UnknownOrMissingWireVersionIsWireVersionStatus sends a
// forward.OnBehalf envelope from a cluster node (mTLS with its SPIFFE node
// certificate) to a QUIC server running the real authentication chain. The
// signed assertion names a forwarding wire version this node does not speak,
// or none. The answer is statusWireVersion with the WireVersionError text
// (channel and both sides' versions) in the error frame -- not the
// StatusUnauthenticated fallback -- and the inner method never runs.
func TestQUICOnBehalf_UnknownOrMissingWireVersionIsWireVersionStatus(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0"))
	ca := replicaforwardtest.NewCA(t)

	var puts atomic.Int32
	kv := &mockKVService{putFn: func(context.Context, string, []byte) error { puts.Add(1); return nil }}
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithUserService(authtest.NewBindingUsers()))
	srv := NewServer(kv, &mockAdminService{}, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-a")), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)

	const forwarder = "node-b"
	client := ca.TLS(t, forwarder)
	client.NextProtos = []string{wire.ProtocolV3}
	nodeKey, ok := client.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		t.Fatal("node key is not a crypto.Signer")
	}
	payload := putPayload(t)

	for _, wv := range []string{"", "qrdb-forward/0-test"} {
		t.Run("wire="+wv, func(t *testing.T) {
			a := forward.RPCBinding("quic", "kv.Put", payload).Assertion(auth.UserSubject(1), replicaforwardtest.CallerTenant, forwarder, time.Now())
			a.WireVersion = wv
			ab, sb, err := forward.Sign(a, nodeKey)
			if err != nil {
				t.Fatalf("sign: %v", err)
			}
			env, err := wire.EncodeOnBehalf(wire.OnBehalf{Method: "kv.Put", Assertion: ab, Signature: sb, Payload: payload})
			if err != nil {
				t.Fatalf("EncodeOnBehalf: %v", err)
			}

			st, body := wireVersionRoundTrip(t, srv.Addr(), client, env)

			if st != statusWireVersion {
				t.Fatalf("status = %s (%q); want %s, the wire-version status", wire.StatusName(st), body, wire.StatusName(statusWireVersion))
			}
			p, err := wire.DecodeErrorPayload(body)
			if err != nil {
				t.Fatalf("DecodeErrorPayload: %v", err)
			}
			peer := "unknown"
			if wv != "" {
				peer = wv
			}
			for _, want := range []string{"replica-forwarding", forward.WireVersion, "speaks [" + peer + "]"} {
				if !strings.Contains(p.Message, want) {
					t.Errorf("error message = %q; want it to name %q", p.Message, want)
				}
			}
			if n := puts.Load(); n != 0 {
				t.Fatalf("kv.Put ran %d times for a forward with no common wire version", n)
			}
		})
	}
}

// wireVersionRoundTrip sends one MethodOnBehalf request to addr as the node
// whose TLS configuration is client and returns the answer.
func wireVersionRoundTrip(t *testing.T, addr string, client *tls.Config, env []byte) (uint16, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := quicgo.DialAddr(ctx, addr, client, &quicgo.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteRequest(stream, wire.MethodOnBehalf, "orders", 7, env); err != nil {
		t.Fatal(err)
	}
	rid, st, body, err := wire.ReadResponse(stream)
	_ = stream.Close()
	if err != nil || rid != 7 {
		t.Fatalf("response %d, %v; want request 7's", rid, err)
	}
	return st, body
}
