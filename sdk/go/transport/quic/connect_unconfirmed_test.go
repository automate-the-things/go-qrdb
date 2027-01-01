// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
