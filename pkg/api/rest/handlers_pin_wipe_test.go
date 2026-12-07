// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recordWipePIN replaces wipePIN with one that records every non-empty slice
// it is handed and then wipes it, and returns the recorded slices.
func recordWipePIN(t *testing.T) func() [][]byte {
	t.Helper()
	var mu sync.Mutex
	var got [][]byte
	orig := wipePIN
	wipePIN = func(p transport.Secret) {
		mu.Lock()
		if len(p) > 0 {
			got = append(got, p)
		}
		mu.Unlock()
		orig(p)
	}
	t.Cleanup(func() { wipePIN = orig })
	return func() [][]byte {
		mu.Lock()
		defer mu.Unlock()
		return append([][]byte(nil), got...)
	}
}

// TestHandlers_WipeDecodedPINs drives every REST handler that decodes a
// transport.Secret and asserts each decoded PIN buffer is all zero once the
// handler returns, whatever the outcome (#1809).
func TestHandlers_WipeDecodedPINs(t *testing.T) {
	const soPIN, userPIN = "so-1234", "u-5678"
	round := &service.QuorumRoundInfo{Domain: seal.DomainUnseal, Op: seal.OpRekey, Required: 3, NewThreshold: 2}
	rekeyOK := func() *mockBarrierService {
		return &mockBarrierService{rekeyStartFn: func(context.Context, seal.QuorumDomain, int, seal.FactorPolicy) (*service.QuorumRoundInfo, error) {
			return round, nil
		}}
	}
	rekeyRefused := func() *mockBarrierService {
		return &mockBarrierService{rekeyStartFn: func(context.Context, seal.QuorumDomain, int, seal.FactorPolicy) (*service.QuorumRoundInfo, error) {
			return nil, pin.ErrPINInvalid
		}}
	}
	revokeOK := func() *mockBarrierService {
		return &mockBarrierService{officerRevokeFn: func(context.Context, seal.QuorumDomain, string, int) (*service.QuorumRoundInfo, error) {
			return round, nil
		}}
	}
	revokeRefused := func() *mockBarrierService {
		return &mockBarrierService{officerRevokeFn: func(context.Context, seal.QuorumDomain, string, int) (*service.QuorumRoundInfo, error) {
			return nil, pin.ErrPINInvalid
		}}
	}
	shamirOK := func() *mockBarrierService {
		return &mockBarrierService{initializeShamirFn: func(context.Context, int, int, seal.FactorPolicy) (*service.ShamirInitInfo, error) {
			return &service.ShamirInitInfo{}, nil
		}}
	}
	recoveryOK := func() *mockBarrierService {
		return &mockBarrierService{generateRecoveryFn: func(context.Context, int, seal.FactorPolicy) (*service.RecoveryKeysInfo, error) {
			return &service.RecoveryKeysInfo{}, nil
		}}
	}
	backendWithSO := func() *stubPINBackend {
		b := newStubPINBackend()
		b.soPINSet, b.storedSOPIN = true, soPIN
		return b
	}
	ceremonyServer := func(initErr error) *Server {
		svc := newCoverageCeremonyService()
		svc.initErr = initErr
		return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0", WithCeremonyService(svc))
	}
	const (
		shamirPath   = "/v1/barrier/shamir/initialize"
		recoveryPath = "/v1/barrier/recovery/generate"
		rekeyPath    = "/v1/barrier/rekey/start"
		revokePath   = "/v1/barrier/officers/revoke"
		ceremonyPath = "/v1/ceremony/initialize"
	)
	shamirBody := `{"threshold":2,"total_shares":3,"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `"`
	recoveryBody := `{"threshold":2,"so_pin":"` + soPIN + `"`
	rekeyBody := `{"domain":"unseal","threshold":2,"so_pin":"` + soPIN + `"`
	revokeBody := `{"domain":"unseal","username":"alice","threshold":2,"so_pin":"` + soPIN + `"`
	ceremonyBody := `{"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `","admin_generate":true`
	// badTail makes the body refused after the PINs were decoded: encoding/json
	// fills every field it can and reports the type error at the end.
	const okTail, badTail = `}`, `,"threshold":"two"}`

	cases := []struct {
		name, path, body string
		srv              func() *Server
		pins             int
		wantStatus       int
	}{
		{"shamir initialize accepted", shamirPath, shamirBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, shamirOK(), newStubPINBackend()) }, 2, http.StatusOK},
		{"shamir initialize PIN refused", shamirPath, shamirBody + okTail,
			func() *Server {
				b := newStubPINBackend()
				b.setSOPINErr = pin.ErrPINInvalid
				return newBarrierPINTestServer(t, shamirOK(), b)
			}, 2, 0},
		{"shamir initialize body refused", shamirPath, shamirBody + badTail,
			func() *Server { return newBarrierPINTestServer(t, shamirOK(), newStubPINBackend()) }, 2, http.StatusBadRequest},
		{"recovery generate accepted", recoveryPath, recoveryBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, recoveryOK(), backendWithSO()) }, 1, http.StatusOK},
		{"recovery generate PIN refused", recoveryPath, `{"threshold":2,"so_pin":"wrong-pin"}`,
			func() *Server { return newBarrierPINTestServer(t, recoveryOK(), backendWithSO()) }, 1, 0},
		{"recovery generate body refused", recoveryPath, recoveryBody + badTail,
			func() *Server { return newBarrierPINTestServer(t, recoveryOK(), backendWithSO()) }, 1, http.StatusBadRequest},
		{"rekey start accepted", rekeyPath, rekeyBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, rekeyOK(), nil) }, 1, http.StatusOK},
		{"rekey start PIN refused", rekeyPath, rekeyBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, rekeyRefused(), nil) }, 1, 0},
		{"rekey start body refused", rekeyPath, rekeyBody + badTail,
			func() *Server { return newBarrierPINTestServer(t, rekeyOK(), nil) }, 1, http.StatusBadRequest},
		{"officer revoke accepted", revokePath, revokeBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, revokeOK(), nil) }, 1, http.StatusOK},
		{"officer revoke PIN refused", revokePath, revokeBody + okTail,
			func() *Server { return newBarrierPINTestServer(t, revokeRefused(), nil) }, 1, 0},
		{"officer revoke body refused", revokePath, revokeBody + badTail,
			func() *Server { return newBarrierPINTestServer(t, revokeOK(), nil) }, 1, http.StatusBadRequest},
		{"ceremony initialize accepted", ceremonyPath, ceremonyBody + okTail,
			func() *Server { return ceremonyServer(nil) }, 2, http.StatusOK},
		{"ceremony initialize PIN refused", ceremonyPath, ceremonyBody + okTail,
			func() *Server { return ceremonyServer(pin.ErrPINInvalid) }, 2, 0},
		{"ceremony initialize body refused", ceremonyPath, ceremonyBody + `,"admin_generate":"yes"}`,
			func() *Server { return ceremonyServer(nil) }, 2, http.StatusBadRequest},
		{"ceremony initialize not leader", ceremonyPath, ceremonyBody + okTail,
			func() *Server {
				return ceremonyServer(&service.AdminCredentialNotLeaderError{LeaderAddress: "10.0.0.2:63001"})
			}, 2, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorded := recordWipePIN(t)
			srv := tc.srv()
			rec := httptest.NewRecorder()
			srv.dispatch(rec, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body)))
			switch {
			case tc.wantStatus != 0:
				assertStatus(t, rec, tc.wantStatus)
			case rec.Code < 400:
				t.Fatalf("status = %d, want a refusal; body %s", rec.Code, rec.Body.String())
			}
			got := recorded()
			if len(got) != tc.pins {
				t.Fatalf("wipePIN was handed %d PIN buffers, want %d", len(got), tc.pins)
			}
			for _, b := range got {
				assertWiped(t, tc.name, b)
			}
		})
	}
}

// TestHandlers_WipeDecodedPINs_LeaderForward proves the Raft follower path
// of ceremony initialize: the body forwarded to the leader still carries the
// PIN, and the follower's decoded buffers are zeroed after the forward.
func TestHandlers_WipeDecodedPINs_LeaderForward(t *testing.T) {
	recorded := recordWipePIN(t)
	var leaderSawBody string
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		leaderSawBody = string(body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"state":"initialized","spki_pin":"pin123"}`))
	}))
	defer leader.Close()

	svc := newCoverageCeremonyService()
	svc.initErr = &service.AdminCredentialNotLeaderError{LeaderAddress: "10.0.0.2:63001"}
	reg := NewPeerAdminRegistry("63002")
	reg.Register("10.0.0.2:63001", leader.URL)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0", WithCeremonyService(svc), WithLeaderForwarding(reg))

	reqBody := `{"so_pin":"so-1234","user_pin":"u-5678","admin_generate":true}`
	rec := httptest.NewRecorder()
	srv.handleCeremonyInitialize(rec, httptest.NewRequest(http.MethodPost, "/v1/ceremony/initialize", strings.NewReader(reqBody)))

	assertStatus(t, rec, http.StatusOK)
	if leaderSawBody != reqBody {
		t.Fatalf("leader saw body %q, want %q", leaderSawBody, reqBody)
	}
	got := recorded()
	if len(got) != 2 {
		t.Fatalf("wipePIN was handed %d PIN buffers, want 2", len(got))
	}
	for _, b := range got {
		assertWiped(t, "leader forward", b)
	}
}
