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

package embedded

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	quicapi "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// startMuteLeader serves a leader's QUIC listener that takes each request and
// never answers it: it closes the connection when drop is set, and otherwise
// leaves the caller waiting. It returns the listener's address and the number
// of requests taken.
func startMuteLeader(t *testing.T, ca *replicaforwardtest.CA, drop bool) (string, *atomic.Int32) {
	t.Helper()
	cfg := ca.TLS(t, "node-1")
	cfg.NextProtos = []string{wire.ProtocolV3}
	ln, err := quicgo.ListenAddr("127.0.0.1:0", cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	taken := new(atomic.Int32)
	go func() {
		for {
			conn, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			go func() {
				for {
					stream, err := conn.AcceptStream(context.Background())
					if err != nil {
						return
					}
					if _, _, _, _, err := wire.ReadRequest(stream); err != nil {
						continue
					}
					taken.Add(1)
					if drop {
						_ = conn.CloseWithError(1, "dropped")
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String(), taken
}

// TestTransport_CeremonyInitialize_ALostLeaderAnswerIsNotTheRefusal: an
// embedded call forwarded to a leader that took it and never answered may have
// been applied. The embedder gets that failure, not the node's refusal naming
// the leader, which would tell it to make the call again. A leader no
// connection opens to was sent nothing, and the refusal is the answer.
func TestTransport_CeremonyInitialize_ALostLeaderAnswerIsNotTheRefusal(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	for name, tc := range map[string]struct {
		leader  func(t *testing.T) (string, *atomic.Int32)
		timeout time.Duration
		want    uint16 // zero: the node's own refusal
	}{
		"connection dropped": {
			leader:  func(t *testing.T) (string, *atomic.Int32) { return startMuteLeader(t, ca, true) },
			timeout: 20 * time.Second,
			want:    wire.StatusUnavailable,
		},
		"deadline passed": {
			leader:  func(t *testing.T) (string, *atomic.Int32) { return startMuteLeader(t, ca, false) },
			timeout: 4 * time.Second,
			want:    wire.StatusDeadlineExceeded,
		},
		"never connected": {
			leader: func(t *testing.T) (string, *atomic.Int32) {
				return replicaforwardtest.ClosedAddr(t), new(atomic.Int32)
			},
			timeout: 200 * time.Millisecond,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr, taken := tc.leader(t)
			members := replicaforwardtest.Members{{NodeID: 1, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolQUIC: addr}}}
			fwd := quicapi.NewFrameForwarder(replicaforward.Config{
				Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
				RootCAs: ca.Pool,
				Timeout: tc.timeout,
			}, ca.TLS(t, "node-a"))
			t.Cleanup(fwd.Close)
			ceremonySvc := &mockCeremonyService{initFn: func(context.Context, ceremony.CeremonyCA) (*service.CeremonyInitResult, error) {
				return nil, &service.AdminCredentialNotLeaderError{LeaderAddress: "raft-leader"}
			}}
			tr, err := New(newMockKVService(), &mockAdminService{}, WithCeremonyService(ceremonySvc), WithReplicaForwarding(fwd, fixedCaller{id: alice}))
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			_, err = tr.CeremonyInitialize(context.Background(), &transport.CeremonyInitializeRequest{})
			var notLeader *service.AdminCredentialNotLeaderError
			if refused := errors.As(err, &notLeader); refused != (tc.want == 0) {
				t.Fatalf("CeremonyInitialize = %v; the node's own refusal = %v, want %v", err, refused, tc.want == 0)
			}
			if tc.want == 0 {
				return
			}
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) || reqErr.StatusCode != int(tc.want) || reqErr.Reason != "" {
				t.Fatalf("CeremonyInitialize = %v; want %s with no refusal reason", err, wire.StatusName(tc.want))
			}
			if n := taken.Load(); n != 1 {
				t.Fatalf("the leader was sent the call %d times; want once", n)
			}
		})
	}
}
