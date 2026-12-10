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

package mcp

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Zeroization of the PINs the holder and ceremony tools decode into a
// transport request (row #1809 slice 4).
//
// recordWipePIN swaps the wipePIN seam for a wrapper that keeps every buffer
// it is handed and then calls the real wipe, so the test can check, after the
// real handler returned, that each buffer the handler decoded is zero. The
// handlers are the production ones; only the services behind them are
// doubles, and they embed the service interface like capturingMCPBarrierSvc.
// ---------------------------------------------------------------------------

// recordWipePIN replaces wipePIN for the test and returns the record of the
// buffers it was handed, in call order. No test using it may be parallel.
func recordWipePIN(t *testing.T) *[]transport.Secret {
	t.Helper()
	orig := wipePIN
	var seen []transport.Secret
	wipePIN = func(p transport.Secret) {
		seen = append(seen, p)
		orig(p)
	}
	t.Cleanup(func() { wipePIN = orig })
	return &seen
}

// capturingMCPHolderSvc records the SO PIN the rekey and revoke tools hand
// the barrier service.
type capturingMCPHolderSvc struct {
	capturingMCPBarrierSvc
	soPIN string
	calls int
}

func (c *capturingMCPHolderSvc) BarrierRekeyStart(_ context.Context, _ seal.QuorumDomain, _ int, _ seal.FactorPolicy, soPIN *secure.Secret) (*service.QuorumRoundInfo, error) {
	c.calls++
	c.soPIN = pintest.String(context.Background(), soPIN)
	if c.err != nil {
		return nil, c.err
	}
	return &service.QuorumRoundInfo{}, nil
}

func (c *capturingMCPHolderSvc) BarrierOfficerRevoke(_ context.Context, _ seal.QuorumDomain, _ string, _ int, soPIN *secure.Secret) (*service.QuorumRoundInfo, error) {
	c.calls++
	c.soPIN = pintest.String(context.Background(), soPIN)
	if c.err != nil {
		return nil, c.err
	}
	return &service.QuorumRoundInfo{}, nil
}

// capturingMCPCeremonySvc records the PINs the ceremony initialize tool hands
// the ceremony service.
type capturingMCPCeremonySvc struct {
	service.CeremonyServicer
	soPIN, userPIN string
	calls          int
	err            error
}

func (c *capturingMCPCeremonySvc) CeremonyInitialize(_ context.Context, _ ceremony.CeremonyCA, opts *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	c.calls++
	c.soPIN, c.userPIN = pintest.String(context.Background(), opts.SOPin), pintest.String(context.Background(), opts.UserPin)
	if c.err != nil {
		return nil, c.err
	}
	return &service.CeremonyInitResult{}, nil
}

// assertRecordedWiped checks the seam saw exactly want non-empty buffers and
// that every one of them is zero now the handler has returned.
func assertRecordedWiped(t *testing.T, what string, seen []transport.Secret, want int) {
	t.Helper()
	n := 0
	for _, b := range seen {
		if len(b) == 0 {
			continue
		}
		n++
		assertMCPWiped(t, what, b)
	}
	if n != want {
		t.Fatalf("%s: wipePIN was handed %d decoded PIN buffers, want %d", what, n, want)
	}
}

func TestMCPTools_WipeDecodedPINs(t *testing.T) {
	const pin = "so-1234"
	pinB64 := base64.StdEncoding.EncodeToString([]byte(pin))
	refused := errors.New("SO PIN refused")

	holderTools := map[string]struct {
		tool    string
		handler func(service.BarrierServicer) mcpserver.ToolHandlerFunc
		args    map[string]any
	}{
		"rekey_start": {
			tool: "qrdb_barrier_rekey_start", handler: handleRekeyStart,
			args: map[string]any{"domain": "unseal", "threshold": float64(2)},
		},
		"officer_revoke": {
			tool: "qrdb_barrier_officer_revoke", handler: handleOfficerRevoke,
			args: map[string]any{"domain": "unseal", "username": "carol"},
		},
	}
	// so_pin is decoded twice by the holder tools: once by the struct
	// decode (the buffer decodeHolderSOPINArgs replaces) and once by
	// pinArg; so_pin_b64 only by pinArg.
	pinForms := map[string]struct {
		key, value string
		buffers    int
	}{
		"so_pin":     {"so_pin", pin, 2},
		"so_pin_b64": {"so_pin_b64", pinB64, 1},
	}

	for name, ht := range holderTools {
		for form, pf := range pinForms {
			for _, svcErr := range []error{nil, refused} {
				label := name + "/" + form
				if svcErr != nil {
					label += "/refused"
				}
				t.Run(label, func(t *testing.T) {
					seen := recordWipePIN(t)
					args := map[string]any{pf.key: pf.value}
					for k, v := range ht.args {
						args[k] = v
					}
					svc := &capturingMCPHolderSvc{capturingMCPBarrierSvc: capturingMCPBarrierSvc{err: svcErr}}
					_, err := ht.handler(svc)(context.Background(), buildCallToolRequest(t, ht.tool, args))
					if svcErr == nil && err != nil {
						t.Fatalf("%s: %v", ht.tool, err)
					}
					if svcErr != nil && !errors.Is(err, refused) {
						t.Fatalf("%s: err = %v, want the service refusal", ht.tool, err)
					}
					if svc.calls != 1 || svc.soPIN != pin {
						t.Fatalf("service calls = %d, SO PIN = %q; want 1, %q", svc.calls, svc.soPIN, pin)
					}
					assertRecordedWiped(t, label, *seen, pf.buffers)
				})
			}
		}

		// Both forms at once: pinArg refuses, and the buffer the struct
		// decode already allocated from so_pin is still wiped.
		t.Run(name+"/both_forms_refused", func(t *testing.T) {
			seen := recordWipePIN(t)
			args := map[string]any{"so_pin": pin, "so_pin_b64": pinB64}
			for k, v := range ht.args {
				args[k] = v
			}
			svc := &capturingMCPHolderSvc{}
			var conflict *SecretArgumentConflictError
			if _, err := ht.handler(svc)(context.Background(), buildCallToolRequest(t, ht.tool, args)); !errors.As(err, &conflict) {
				t.Fatalf("%s: err = %v, want *SecretArgumentConflictError", ht.tool, err)
			}
			if svc.calls != 0 {
				t.Fatal("the service was reached from a refused call")
			}
			assertRecordedWiped(t, name+"/both_forms_refused", *seen, 1)
		})
	}

	const userPIN = "user-5678"
	for form, pf := range pinForms {
		for _, svcErr := range []error{nil, refused} {
			label := "ceremony_initialize/" + form
			if svcErr != nil {
				label += "/refused"
			}
			t.Run(label, func(t *testing.T) {
				seen := recordWipePIN(t)
				svc := &capturingMCPCeremonySvc{err: svcErr}
				args := map[string]any{"admin_generate": true, pf.key: pf.value, "user_pin": userPIN}
				_, err := handleCeremonyInitialize(svc, nil)(context.Background(),
					buildCallToolRequest(t, "qrdb_ceremony_initialize", args))
				if svcErr == nil && err != nil {
					t.Fatalf("qrdb_ceremony_initialize: %v", err)
				}
				if svcErr != nil && !errors.Is(err, refused) {
					t.Fatalf("qrdb_ceremony_initialize: err = %v, want the service refusal", err)
				}
				if svc.calls != 1 || svc.soPIN != pin || svc.userPIN != userPIN {
					t.Fatalf("service calls = %d, PINs = %q, %q; want 1, %q, %q",
						svc.calls, svc.soPIN, svc.userPIN, pin, userPIN)
				}
				// The ceremony tool strips the PINs before its struct
				// decode, so the seam sees the SO and the user PIN once.
				assertRecordedWiped(t, label, *seen, 2)
			})
		}
	}
}
