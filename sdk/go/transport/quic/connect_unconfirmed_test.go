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
	"errors"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refuseEveryRequest answers each request on conn with UNAVAILABLE and body, an
// encoded error payload.
func refuseEveryRequest(conn *quicgo.Conn, body []byte) {
	for {
		stream, err := conn.AcceptStream(context.Background())
		if err != nil {
			return
		}
		if _, _, requestID, _, err := wire.ReadRequest(stream); err == nil {
			_ = wire.WriteResponse(stream, requestID, wire.StatusUnavailable, body)
		}
		_ = stream.Close()
	}
}

// TestTransport_Connect_UnconfirmedSealStateIsRetryable: a node that cannot
// confirm the cluster seal state refuses Connect's health probe. Connect fails
// at the caller's bound with a ConnectionError that still reads as retryable
// and unavailable.
func TestTransport_Connect_UnconfirmedSealStateIsRetryable(t *testing.T) {
	body, err := wire.EncodeErrorPayload(wire.StatusUnavailable, wire.ErrorPayload{
		Message: "clusterseal: this node cannot confirm the cluster seal state; retry",
		Info:    &wire.ErrorInfo{Domain: transport.RefusalDomain, Reason: replicaforward.ReasonSealStateUnconfirmed},
	})
	if err != nil {
		t.Fatalf("EncodeErrorPayload: %v", err)
	}
	serverCfg, clientCfg := e2eTLS(t)
	ln, err := quicgo.ListenAddr("127.0.0.1:0", serverCfg, &quicgo.Config{MaxIdleTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			go refuseEveryRequest(conn, body)
		}
	}()
	tr := newConnectTransport(t, ln.Addr().String(), clientCfg, 1500*time.Millisecond)

	err = tr.Connect(context.Background())
	if _, ok := errors.AsType[*transport.ConnectionError](err); !ok {
		t.Fatalf("Connect error = %T %v, want a ConnectionError", err, err)
	}
	if !dberrors.IsRetryable(err) || dberrors.Code(err) != dberrors.ErrUnavailable {
		t.Errorf("IsRetryable = %v, Code = %v for %v, want true and the unavailable code", dberrors.IsRetryable(err), dberrors.Code(err), err)
	}
}
