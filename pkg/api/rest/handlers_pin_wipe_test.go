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

//go:build !integration

package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recordPINWipes replaces the wipePIN seam with a wrapper that records every
// non-empty buffer it is handed and then runs the production wipe. The seam
// is restored when the (sub)test ends; callers never run in parallel.
func recordPINWipes(t *testing.T) *[][]byte {
	t.Helper()
	orig := wipePIN
	var got [][]byte
	wipePIN = func(p transport.Secret) {
		if len(p) > 0 {
			got = append(got, p)
		}
		orig(p)
	}
	t.Cleanup(func() { wipePIN = orig })
	return &got
}

// assertPINsWiped checks the handler handed the seam exactly want decoded
// PIN buffers and that every one of them is all zero after it returned.
func assertPINsWiped(t *testing.T, what string, got *[][]byte, want int) {
	t.Helper()
	if len(*got) != want {
		t.Fatalf("%s: the handler wiped %d decoded PIN buffers, want %d", what, len(*got), want)
	}
	for _, b := range *got {
		assertWiped(t, what, b)
	}
}

func postPINJSON(srv *Server, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

// TestHandlers_WipeDecodedPINs drives the five REST handlers that decode a
// PIN into a transport.Secret, as built, and proves each decoded buffer is
// zero when the handler returns: on success, on a service refusal and on a
// field the decode refuses after the PIN was decoded (go-qrdb#1809). The
// service still sees the right PIN, so the deferred wipe runs only after it
// has finished with its copy.
func TestHandlers_WipeDecodedPINs(t *testing.T) {
	const (
		soPIN   = "so-1234"
		userPIN = "u-5678"
	)
	refused := errors.New("refused by the service")
	round := &service.QuorumRoundInfo{Domain: seal.DomainUnseal, Op: seal.OpRekey, Required: 3, NewThreshold: 2}

	t.Run("shamir initialize", func(t *testing.T) {
		const path = "/v1/barrier/shamir/initialize"
		okBody := `{"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `","threshold":2,"total_shares":3}`
		for _, tc := range []struct {
			name       string
			body       string
			svcErr     error
			wantStatus int
			wantReach  bool
		}{
			{"success", okBody, nil, http.StatusOK, true},
			{"service refusal", okBody, refused, http.StatusInternalServerError, true},
			{"field refusal", `{"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `","threshold":"two"}`, nil, http.StatusBadRequest, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				wiped := recordPINWipes(t)
				backend := newStubPINBackend()
				svc := &mockBarrierService{
					initializeShamirFn: func(context.Context, int, int, seal.FactorPolicy) (*service.ShamirInitInfo, error) {
						if tc.svcErr != nil {
							return nil, tc.svcErr
						}
						return &service.ShamirInitInfo{Threshold: 2, TotalShares: 3, ShareCount: 3}, nil
					},
				}
				rec := postPINJSON(newBarrierPINTestServer(t, svc, backend), path, tc.body)
				assertStatus(t, rec, tc.wantStatus)
				if tc.wantReach {
					if backend.storedSOPIN != soPIN || backend.storedUserPIN != userPIN {
						t.Fatalf("backend got SO %q user %q, want %q %q", backend.storedSOPIN, backend.storedUserPIN, soPIN, userPIN)
					}
				} else if backend.setSOPINCalls != 0 || backend.setUserPINCalls != 0 {
					t.Fatalf("a refused body reached the PIN backend")
				}
				assertPINsWiped(t, "shamir initialize "+tc.name, wiped, 2)
			})
		}
	})

	t.Run("recovery generate", func(t *testing.T) {
		const path = "/v1/barrier/recovery/generate"
		okBody := `{"so_pin":"` + soPIN + `","threshold":2}`
		for _, tc := range []struct {
			name       string
			body       string
			svcErr     error
			wantStatus int
			wantVerify int
		}{
			{"success", okBody, nil, http.StatusOK, 1},
			{"service refusal", okBody, refused, http.StatusInternalServerError, 1},
			{"wrong PIN", `{"so_pin":"wrong","threshold":2}`, nil, http.StatusUnauthorized, 1},
			{"field refusal", `{"so_pin":"` + soPIN + `","threshold":"two"}`, nil, http.StatusBadRequest, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				wiped := recordPINWipes(t)
				backend := newStubPINBackend()
				backend.soPINSet = true
				backend.storedSOPIN = soPIN
				var generated bool
				svc := &mockBarrierService{
					generateRecoveryFn: func(context.Context, int, seal.FactorPolicy) (*service.RecoveryKeysInfo, error) {
						generated = true
						if tc.svcErr != nil {
							return nil, tc.svcErr
						}
						return &service.RecoveryKeysInfo{Threshold: 2, Total: 3, ShareCount: 3}, nil
					},
				}
				rec := postPINJSON(newBarrierPINTestServer(t, svc, backend), path, tc.body)
				assertStatus(t, rec, tc.wantStatus)
				if backend.verifyCalls != tc.wantVerify {
					t.Fatalf("SO PIN verified %d times, want %d", backend.verifyCalls, tc.wantVerify)
				}
				// The service runs only once the backend accepted the PIN,
				// so reaching it proves the backend saw the right one.
				wantGenerated := tc.name == "success" || tc.name == "service refusal"
				if generated != wantGenerated {
					t.Fatalf("recovery generation reached = %v, want %v", generated, wantGenerated)
				}
				assertPINsWiped(t, "recovery generate "+tc.name, wiped, 1)
			})
		}
	})

	holderRoutes := []struct {
		name, path, okBody, badBody string
		svc                         func(err error) *mockBarrierService
	}{
		{
			"rekey start", "/v1/barrier/rekey/start",
			`{"domain":"unseal","threshold":2,"so_pin":"` + soPIN + `"}`,
			`{"domain":"unseal","so_pin":"` + soPIN + `","threshold":"two"}`,
			func(err error) *mockBarrierService {
				return &mockBarrierService{rekeyStartFn: func(context.Context, seal.QuorumDomain, int, seal.FactorPolicy) (*service.QuorumRoundInfo, error) {
					if err != nil {
						return nil, err
					}
					return round, nil
				}}
			},
		},
		{
			"officer revoke", "/v1/barrier/officers/revoke",
			`{"domain":"unseal","username":"alice","threshold":2,"so_pin":"` + soPIN + `"}`,
			`{"domain":"unseal","username":"alice","so_pin":"` + soPIN + `","threshold":"two"}`,
			func(err error) *mockBarrierService {
				return &mockBarrierService{officerRevokeFn: func(context.Context, seal.QuorumDomain, string, int) (*service.QuorumRoundInfo, error) {
					if err != nil {
						return nil, err
					}
					return round, nil
				}}
			},
		},
	}
	for _, route := range holderRoutes {
		for _, tc := range []struct {
			name       string
			body       string
			svcErr     error
			wantStatus int
			wantPINs   int
		}{
			{"success", route.okBody, nil, http.StatusOK, 1},
			{"service refusal", route.okBody, pin.ErrPINInvalid, http.StatusUnauthorized, 1},
			{"field refusal", route.badBody, nil, http.StatusBadRequest, 0},
		} {
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				wiped := recordPINWipes(t)
				svc := route.svc(tc.svcErr)
				rec := postPINJSON(newBarrierPINTestServer(t, svc, nil), route.path, tc.body)
				assertStatus(t, rec, tc.wantStatus)
				if len(svc.soPINs) != tc.wantPINs || (tc.wantPINs == 1 && svc.soPINs[0] != soPIN) {
					t.Fatalf("the service was handed SO PINs %q, want %d of %q", svc.soPINs, tc.wantPINs, soPIN)
				}
				assertPINsWiped(t, route.name+" "+tc.name, wiped, 1)
			})
		}
	}

	t.Run("ceremony initialize", func(t *testing.T) {
		const path = "/v1/ceremony/initialize"
		okBody := `{"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `","admin_generate":true}`
		for _, tc := range []struct {
			name       string
			body       string
			svcErr     error
			wantStatus int
			wantReach  bool
		}{
			{"success", okBody, nil, http.StatusOK, true},
			{"service refusal", okBody, refused, http.StatusInternalServerError, true},
			{"field refusal", `{"so_pin":"` + soPIN + `","user_pin":"` + userPIN + `","threshold":"two"}`, nil, http.StatusBadRequest, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				wiped := recordPINWipes(t)
				svc := newCoverageCeremonyService()
				svc.initErr = tc.svcErr
				srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0",
					WithCeremonyService(svc), WithCeremonyCA(&coverageCeremonyCA{}))
				rec := postPINJSON(srv, path, tc.body)
				assertStatus(t, rec, tc.wantStatus)
				got := svc.capturedInitOpts
				if tc.wantReach {
					if got == nil || svc.capturedSOPIN != soPIN || svc.capturedUserPIN != userPIN {
						t.Fatalf("the ceremony service was handed SO %q user %q, want SO %q user %q", svc.capturedSOPIN, svc.capturedUserPIN, soPIN, userPIN)
					}
				} else if got != nil {
					t.Fatalf("a refused body reached the ceremony service")
				}
				assertPINsWiped(t, "ceremony initialize "+tc.name, wiped, 2)
			})
		}

		// A follower forwards the raw body to the leader; wiping its own
		// decoded copy must not change what the leader receives.
		t.Run("follower forwards", func(t *testing.T) {
			wiped := recordPINWipes(t)
			var leaderSawBody string
			leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				leaderSawBody = string(body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"state":"initialized","spki_pin":"pin123"}`))
			}))
			defer leader.Close()

			svc := newCoverageCeremonyService()
			svc.initErr = &service.AdminCredentialNotLeaderError{LeaderAddress: "10.0.0.2:63001"}
			reg := NewPeerAdminRegistry("63002")
			reg.Register("10.0.0.2:63001", leader.URL)
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0",
				WithCeremonyService(svc), WithLeaderForwarding(reg))

			rec := postPINJSON(srv, path, okBody)
			assertStatus(t, rec, http.StatusOK)
			if leaderSawBody != okBody {
				t.Fatalf("leader saw body %q, want %q", leaderSawBody, okBody)
			}
			if got := svc.capturedInitOpts; got == nil || svc.capturedSOPIN != soPIN || svc.capturedUserPIN != userPIN {
				t.Fatalf("the follower's ceremony service was handed SO %q user %q", svc.capturedSOPIN, svc.capturedUserPIN)
			}
			assertPINsWiped(t, "ceremony initialize follower", wiped, 2)
		})
	})
}
