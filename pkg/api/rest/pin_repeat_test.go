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
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/pinwipe"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRESTHandlers_RepeatedPINFieldWipesEveryBuffer (#1809): a body that
// repeats so_pin/user_pin still leaves exactly one live buffer per field for
// the handler's deferred wipe, and the recorder sees it zeroed. The buffers
// the repeats replaced are wiped by transport.Secret.UnmarshalJSON, which
// TestRESTRequests_RepeatedPINFieldWipesTheReplacedBuffer pins per request
// type.
func TestRESTHandlers_RepeatedPINFieldWipesEveryBuffer(t *testing.T) {
	s := &Server{
		barrierSvc:       pinWipeBarrierSvc{},
		ceremonySvc:      pinWipeCeremonySvc{},
		tenantSvc:        &mockTenantService{},
		tenantOnboarding: pinWipeOnboardingSvc{},
	}
	cases := []struct {
		name    string
		handler http.HandlerFunc
		body    string
		want    int
	}{
		{"barrier_initialize", s.handleBarrierInitialize,
			`{"secret":"czNjcmV0","so_pin":"1111","so_pin":"3333","user_pin":"2222","user_pin":"4444"}`, 2},
		{"barrier_seal", s.handleBarrierSeal, `{"so_pin":"1111","so_pin":"3333"}`, 1},
		{"barrier_rekey_start", s.handleBarrierRekeyStart,
			`{"domain":"unseal","threshold":2,"so_pin":"1111","so_pin":"3333"}`, 1},
		{"ceremony_initialize", s.handleCeremonyInitialize,
			`{"so_pin":"1111","user_pin":"2222","so_pin":"3333","user_pin":"4444"}`, 2},
		{"tenant_create", s.handleCreateTenant,
			`{"id":"t1","name":"T1","so_pin":"1111","so_pin":"3333"}`, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &pinwipe.Recorder{}
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			req = req.WithContext(pinwipe.With(req.Context(), rec))
			w := httptest.NewRecorder()
			tc.handler(w, req)
			if w.Code < 400 {
				t.Fatalf("handler succeeded against a refusing service: %d %s", w.Code, w.Body.String())
			}
			n, zero := rec.AllZero()
			if n != tc.want {
				t.Fatalf("wiped %d PIN buffers, want %d (status %d %s)", n, tc.want, w.Code, w.Body.String())
			}
			if !zero {
				t.Fatal("a decoded PIN buffer is not zero after the call")
			}
		})
	}
}

// TestRESTRequests_RepeatedPINFieldWipesTheReplacedBuffer decodes each PIN
// request type the REST handlers decode, the way they decode it, then decodes
// a body that repeats the PIN fields into the same value: every buffer a
// repeat replaced must be zero.
func TestRESTRequests_RepeatedPINFieldWipesTheReplacedBuffer(t *testing.T) {
	type pins = []*transport.Secret
	cases := []struct {
		name   string
		target func() (any, pins)
	}{
		{"barrierInitializeRequest", func() (any, pins) {
			v := &barrierInitializeRequest{}
			return v, pins{&v.SOPin, &v.UserPin}
		}},
		{"barrierSealRequest", func() (any, pins) {
			v := &barrierSealRequest{}
			return v, pins{&v.SOPin}
		}},
		{"barrierChangePassphraseRequest", func() (any, pins) {
			v := &barrierChangePassphraseRequest{}
			return v, pins{&v.SOPin}
		}},
		{"BarrierInitializeShamirRequest", func() (any, pins) {
			v := &transport.BarrierInitializeShamirRequest{}
			return v, pins{&v.SOPin, &v.UserPin}
		}},
		{"BarrierGenerateRecoveryKeysRequest", func() (any, pins) {
			v := &transport.BarrierGenerateRecoveryKeysRequest{}
			return v, pins{&v.SOPin}
		}},
		{"RekeyStartRequest", func() (any, pins) {
			v := &transport.RekeyStartRequest{}
			return v, pins{&v.SOPin}
		}},
		{"OfficerRevokeRequest", func() (any, pins) {
			v := &transport.OfficerRevokeRequest{}
			return v, pins{&v.SOPin}
		}},
		{"CeremonyInitializeRequest", func() (any, pins) {
			v := &transport.CeremonyInitializeRequest{}
			return v, pins{&v.SOPin, &v.UserPin}
		}},
		{"signCSRRequest", func() (any, pins) {
			v := &signCSRRequest{}
			return v, pins{&v.SOPin}
		}},
		{"createTenantRequest", func() (any, pins) {
			v := &createTenantRequest{}
			return v, pins{&v.SOPin}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, fields := tc.target()
			stream := `{"so_pin":"1111","user_pin":"2222"}` +
				`{"so_pin":"3333","user_pin":"4444","so_pin":"5555","user_pin":"6666"}`
			dec := json.NewDecoder(strings.NewReader(stream))
			if err := dec.Decode(v); err != nil {
				t.Fatalf("first decode: %v", err)
			}
			held := make([][]byte, len(fields))
			for i, f := range fields {
				if len(*f) == 0 {
					t.Fatalf("field %d did not decode", i)
				}
				held[i] = *f
			}
			if err := dec.Decode(v); err != nil {
				t.Fatalf("repeated decode: %v", err)
			}
			for i, f := range fields {
				if !bytes.Equal(held[i], make([]byte, len(held[i]))) {
					t.Fatalf("field %d: the replaced PIN buffer is not zero", i)
				}
				if got := string(*f); got != "5555" && got != "6666" {
					t.Fatalf("field %d: last occurrence did not win: %q", i, got)
				}
			}
		})
	}
}
