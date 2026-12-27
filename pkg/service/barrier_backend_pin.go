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
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// This file is the backend PIN of an unseal request: the PIN of the embedding
// program's own key backend, which the node carries and never reads.

// backendPINAuditAttribute is the attribute of an unseal's audit record that
// says a backend PIN was carried and what became of it: one of the outcomes
// below, never the PIN and never the receiver's text.
const backendPINAuditAttribute = "backend_pin"

const (
	backendPINAccepted     = "accepted"
	backendPINRefused      = "refused"
	backendPINUnsupported  = "unsupported"
	backendPINNotDelivered = "not_delivered"
)

// WithBackendPinReceiver has the barrier service hand the backend PIN of an
// unseal request to receive once the barrier is open. receive may be called by
// several requests at once. pin is borrowed: it is zeroed when receive
// returns. A nil receive is none: a request carrying a PIN is then refused
// with *seal.BackendPinUnsupportedError.
func WithBackendPinReceiver(receive func(ctx context.Context, pin []byte) error) BarrierServiceOption {
	return func(b *BarrierService) { b.receiveBackendPIN = receive }
}

// WithBarrierAuditLogger sets the sink of the service's own audit records: one
// per unseal request that carries a backend PIN. Without it none is written.
func WithBarrierAuditLogger(l audit.AuditLogger) BarrierServiceOption {
	return func(b *BarrierService) { b.audit = l }
}

// backendPINUnsealer is a BarrierServicer that takes a backend PIN.
type backendPINUnsealer interface {
	unsealWithBackendPIN(ctx context.Context, secret, pin []byte) error
}

// UnsealWithBackendPin is the unseal every transport serves. With no
// backendPin it is svc.BarrierUnseal. With one, the PIN is handed to the
// program's receiver once the barrier is open, and never before:
//
//   - A service with no receiver refuses with *seal.BackendPinUnsupportedError
//     before the barrier is touched.
//   - A failed unseal is returned and the receiver is not called.
//   - A PIN the receiver refuses gives *seal.BackendPinRefusedError; the
//     barrier stays open.
//   - On a barrier that is already open the PIN is handed over and the barrier
//     left as it is. The transport has checked seal:unseal by then. A request
//     of the sealed window, which carries no identity, is authorized by the
//     unseal secret alone; an open barrier checks none, so such a request is
//     refused with seal.ErrAlreadyUnsealed and the receiver is not called.
//
// Both slices are borrowed. backendPin is zeroed on return.
func UnsealWithBackendPin(ctx context.Context, svc BarrierServicer, secret, backendPin []byte) error {
	if len(backendPin) == 0 {
		return svc.BarrierUnseal(ctx, secret)
	}
	defer secure.Wipe(backendPin)
	u, ok := svc.(backendPINUnsealer)
	if !ok {
		return &seal.BackendPinUnsupportedError{}
	}
	return u.unsealWithBackendPIN(ctx, secret, backendPin)
}

func (s *BarrierService) unsealWithBackendPIN(ctx context.Context, secret, pin []byte) error {
	if s.receiveBackendPIN == nil {
		s.auditBackendPIN(ctx, "denied:backend_pin_unsupported", backendPINUnsupported)
		return &seal.BackendPinUnsupportedError{}
	}
	if err := s.BarrierUnseal(ctx, secret); err != nil {
		if !errors.Is(err, seal.ErrAlreadyUnsealed) || sealedwindow.Anonymous(ctx) {
			s.auditBackendPIN(ctx, "failure:unseal", backendPINNotDelivered)
			return err
		}
	}
	if err := s.receiveBackendPIN(ctx, pin); err != nil {
		s.auditBackendPIN(ctx, "failure:backend_pin_refused", backendPINRefused)
		return &seal.BackendPinRefusedError{Err: err}
	}
	s.auditBackendPIN(ctx, "success", backendPINAccepted)
	return nil
}

// auditBackendPIN records an unseal request that carried a backend PIN. The
// record is post-hoc: the barrier is open or the request already refused.
func (s *BarrierService) auditBackendPIN(ctx context.Context, outcome, pinOutcome string) {
	var actor string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
	}
	audit.EmitBestEffort(ctx, s.audit, "barrier", audit.AuditEvent{
		Actor:      actor,
		Resource:   "barrier",
		Action:     "unseal",
		Outcome:    outcome,
		Attributes: map[string]any{backendPINAuditAttribute: pinOutcome},
	})
}
