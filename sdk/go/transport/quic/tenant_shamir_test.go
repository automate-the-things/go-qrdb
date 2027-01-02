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
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"sync"
	"testing"
	"time"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// shamirSplitRecorder answers a Shamir barrier init the way a node does: the
// first request is answered with the prepared split, the second, which must
// echo it, completes. It records the options of every request, resolved.
// Every other TenantServicer method is the nil embedded interface.
type shamirSplitRecorder struct {
	tenant.TenantServicer
	mu        sync.Mutex
	secondErr error
	got       []tenant.TenantBarrierInitSettings
}

func (s *shamirSplitRecorder) TenantBarrierInitWithStrategy(_ context.Context, id string, _ []byte, _, _ int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, opts ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	s.mu.Lock()
	s.got = append(s.got, tenant.ResolveTenantBarrierInitOptions(opts...))
	n := len(s.got)
	s.mu.Unlock()
	if n > 1 && s.secondErr != nil {
		return nil, s.secondErr
	}
	return &tenant.TenantBarrierInitResult{
		TenantID: id, Strategy: "shamir", Threshold: 2, TotalShares: 2,
		Roster: []byte("roster"), UnsealKeyCheck: []byte("check"),
	}, nil
}

// calls returns a copy of the requests recorded so far. The server answers
// on its own goroutine, so the test reads them under the same lock.
func (s *shamirSplitRecorder) calls() []tenant.TenantBarrierInitSettings {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]tenant.TenantBarrierInitSettings(nil), s.got...)
}

// newShamirRoundTrip starts the REAL QUIC server over svc and connects the
// REAL SDK QUIC transport to it.
func newShamirRoundTrip(t *testing.T, svc tenant.TenantServicer) *Transport {
	t.Helper()
	serverCfg, clientCfg := e2eTLS(t)
	srv := quicserver.NewServer(nil, roundTripAdmin{}, "127.0.0.1:0",
		quicserver.WithTLS(serverCfg),
		quicserver.WithTenantService(svc),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	tr, err := New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientCfg), transport.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func shamirInitRequest(t *testing.T) *transport.TenantBarrierInitRequest {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return &transport.TenantBarrierInitRequest{TenantID: "acme", Strategy: "shamir", Threshold: 2, Shares: 2, Signer: key}
}

// The first request echoes nothing and gets the split; the second carries
// the split back over QUIC, with the owner's statement over it.
func TestQUICRoundTrip_TenantBarrierInit_ShamirEchoesTheSplit(t *testing.T) {
	svc := &shamirSplitRecorder{}
	resp, err := newShamirRoundTrip(t, svc).TenantBarrierInit(context.Background(), shamirInitRequest(t))
	if err != nil {
		t.Fatalf("TenantBarrierInit: %v", err)
	}
	got := svc.calls()
	if len(got) != 2 {
		t.Fatalf("service called %d times, want 2", len(got))
	}
	if first := got[0]; first.PreparedRoster != nil || first.PreparedUnsealKeyCheck != nil || first.InitStatement != nil {
		t.Fatalf("first request carried %+v, want no echo", first)
	}
	second := got[1]
	if string(second.PreparedRoster) != "roster" || string(second.PreparedUnsealKeyCheck) != "check" {
		t.Fatalf("second request carried %+v, want the first answer's split", second)
	}
	if len(second.InitStatement) == 0 {
		t.Fatal("second request carried no statement over the split")
	}
	if string(resp.Roster) != "roster" || string(resp.UnsealKeyCheck) != "check" {
		t.Fatalf("response %+v, want the split", resp)
	}
}

// A node that refuses the echo fails the init, naming the field.
func TestQUICRoundTrip_TenantBarrierInit_ShamirMismatchedEchoIsRefused(t *testing.T) {
	svc := &shamirSplitRecorder{secondErr: &seal.PreparedShamirMismatchError{Field: "roster"}}
	_, err := newShamirRoundTrip(t, svc).TenantBarrierInit(context.Background(), shamirInitRequest(t))
	if err == nil {
		t.Fatal("a refused echo was reported as success")
	}
	if !strings.Contains(err.Error(), "roster") {
		t.Fatalf("error %q does not name the roster", err)
	}
	got := svc.calls()
	if len(got) != 2 {
		t.Fatalf("service called %d times, want 2", len(got))
	}
}
