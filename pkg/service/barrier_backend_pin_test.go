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

package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

const (
	pinTestSecret = "unseal-secret"
	pinTestPIN    = "backend-pin"
)

// pinTestBarrier returns an initialised, sealed barrier whose unseal secret is
// pinTestSecret.
func pinTestBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	// The deferred strategy checks the secret it is given; the bound one
	// opens the barrier for any.
	strategy := seal.NewDeferredSoftwareStrategy()
	b, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte(pinTestSecret))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return b
}

func TestUnsealWithBackendPin(t *testing.T) {
	refusal := errors.New("wrong PIN")
	tests := []struct {
		name       string
		ctx        context.Context
		open       bool // the barrier is open before the call
		noReceiver bool
		secret     string
		refuse     error
		wantErr    func(error) bool
		wantCalls  int
		wantSealed bool
		wantAudit  audit.AuditEvent
	}{
		{
			name: "accepted once open", secret: pinTestSecret, wantCalls: 1,
			wantAudit: audit.AuditEvent{Outcome: "success", Attributes: map[string]any{"backend_pin": "accepted"}},
		},
		{
			name: "failed unseal", secret: "wrong", wantSealed: true,
			wantErr:   func(err error) bool { return !errors.Is(err, seal.ErrAlreadyUnsealed) },
			wantAudit: audit.AuditEvent{Outcome: "failure:unseal", Attributes: map[string]any{"backend_pin": "not_delivered"}},
		},
		{
			name: "no receiver", secret: pinTestSecret, noReceiver: true, wantSealed: true,
			wantErr: func(err error) bool {
				_, ok := errors.AsType[*seal.BackendPinUnsupportedError](err)
				return ok
			},
			wantAudit: audit.AuditEvent{Outcome: "denied:backend_pin_unsupported", Attributes: map[string]any{"backend_pin": "unsupported"}},
		},
		{
			name: "refused by the receiver", secret: pinTestSecret, refuse: refusal, wantCalls: 1,
			wantErr: func(err error) bool {
				_, ok := errors.AsType[*seal.BackendPinRefusedError](err)
				return ok && errors.Is(err, refusal)
			},
			wantAudit: audit.AuditEvent{Outcome: "failure:backend_pin_refused", Attributes: map[string]any{"backend_pin": "refused"}},
		},
		{
			name: "open barrier", open: true, wantCalls: 1,
			wantAudit: audit.AuditEvent{Outcome: "success", Attributes: map[string]any{"backend_pin": "accepted"}},
		},
		{
			// A sealed-window request is authorized by the unseal secret,
			// which an open barrier does not check.
			name: "open barrier, anonymous", open: true, secret: pinTestSecret,
			ctx:       sealedwindow.WithAnonymous(context.Background()),
			wantErr:   func(err error) bool { return errors.Is(err, seal.ErrAlreadyUnsealed) },
			wantAudit: audit.AuditEvent{Outcome: "failure:unseal", Attributes: map[string]any{"backend_pin": "not_delivered"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			barrier := pinTestBarrier(t)
			if tt.open {
				if err := barrier.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte(pinTestSecret))); err != nil {
					t.Fatalf("Unseal: %v", err)
				}
			}
			calls := 0
			var handed []byte
			receive := func(_ context.Context, pin []byte) error {
				calls++
				handed = pin
				if barrier.IsSealed() {
					t.Error("the receiver was called before the barrier was open")
				}
				if string(pin) != pinTestPIN {
					t.Errorf("the receiver got %q, want %q", pin, pinTestPIN)
				}
				return tt.refuse
			}
			if tt.noReceiver {
				receive = nil
			}
			trail := audit.NewRingBuffer(4)
			svc := NewBarrierService(barrier, WithBackendPinReceiver(receive), WithBarrierAuditLogger(trail))
			ctx := tt.ctx
			if ctx == nil {
				ctx = auth.WithIdentity(context.Background(), &auth.Identity{Subject: "operator"})
				tt.wantAudit.Actor = "operator"
			}

			pin := []byte(pinTestPIN)
			err := UnsealWithBackendPin(ctx, svc, []byte(tt.secret), pin)
			if tt.wantErr == nil && err != nil || tt.wantErr != nil && (err == nil || !tt.wantErr(err)) {
				t.Fatalf("UnsealWithBackendPin = %v", err)
			}
			if calls != tt.wantCalls {
				t.Fatalf("the receiver was called %d times, want %d", calls, tt.wantCalls)
			}
			if barrier.IsSealed() != tt.wantSealed {
				t.Fatalf("sealed = %v, want %v", barrier.IsSealed(), tt.wantSealed)
			}
			if !bytes.Equal(pin, make([]byte, len(pin))) || !bytes.Equal(handed, make([]byte, len(handed))) {
				t.Fatal("a copy of the PIN outlived the call")
			}
			events := trail.Snapshot()
			if len(events) != 1 {
				t.Fatalf("%d audit records, want 1", len(events))
			}
			ev, want := events[0], tt.wantAudit
			if ev.Actor != want.Actor || ev.Resource != "barrier" || ev.Action != "unseal" || ev.Outcome != want.Outcome || !reflect.DeepEqual(ev.Attributes, want.Attributes) {
				t.Fatalf("audit record = %+v, want %+v", ev, want)
			}
		})
	}
}

// Without a PIN the request is the plain unseal: no receiver is needed, none
// is called and the service writes no record of its own.
func TestUnsealWithBackendPin_NoPIN(t *testing.T) {
	trail := audit.NewRingBuffer(4)
	barrier := pinTestBarrier(t)
	svc := NewBarrierService(barrier, WithBarrierAuditLogger(trail), WithBackendPinReceiver(func(context.Context, []byte) error {
		t.Error("the receiver was called for a request without a PIN")
		return nil
	}))
	if err := UnsealWithBackendPin(context.Background(), svc, []byte(pinTestSecret), nil); err != nil {
		t.Fatalf("UnsealWithBackendPin: %v", err)
	}
	if barrier.IsSealed() || len(trail.Snapshot()) != 0 {
		t.Fatalf("sealed = %v with %d audit records, want an open barrier and none", barrier.IsSealed(), len(trail.Snapshot()))
	}
	if err := UnsealWithBackendPin(context.Background(), svc, []byte(pinTestSecret), nil); !errors.Is(err, seal.ErrAlreadyUnsealed) {
		t.Fatalf("unseal of an open barrier without a PIN = %v, want seal.ErrAlreadyUnsealed", err)
	}
}

// plainBarrierServicer is a BarrierServicer that takes no backend PIN.
type plainBarrierServicer struct{ BarrierServicer }

// A service that takes no PIN refuses one unread, wiped all the same; the
// service of a node without a barrier refuses the verb itself.
func TestUnsealWithBackendPin_ServiceTakesNone(t *testing.T) {
	pin := []byte(pinTestPIN)
	err := UnsealWithBackendPin(context.Background(), plainBarrierServicer{}, []byte(pinTestSecret), pin)
	if _, ok := errors.AsType[*seal.BackendPinUnsupportedError](err); !ok {
		t.Fatalf("UnsealWithBackendPin = %v, want *seal.BackendPinUnsupportedError", err)
	}
	if !bytes.Equal(pin, make([]byte, len(pin))) {
		t.Fatal("the refused PIN was not wiped")
	}
	disabled, err := NewSealDisabledBarrierService(context.Background())
	if err != nil {
		t.Fatalf("NewSealDisabledBarrierService: %v", err)
	}
	err = UnsealWithBackendPin(context.Background(), disabled, nil, []byte(pinTestPIN))
	if _, ok := errors.AsType[*SealDisabledError](err); !ok {
		t.Fatalf("UnsealWithBackendPin on a seal-disabled node = %v, want *SealDisabledError", err)
	}
}
