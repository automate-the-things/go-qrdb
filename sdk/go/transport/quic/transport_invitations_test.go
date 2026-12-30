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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRedeemInvitationWithFactor_EmbeddedOnlyRefusal checks that both steps
// of a redemption with a factor are refused on a Transport that is never
// dialled: the enroller lives in the host process, so no remote serves them.
func TestRedeemInvitationWithFactor_EmbeddedOnlyRefusal(t *testing.T) {
	ctx := context.Background()
	tr := &Transport{}
	calls := map[string]func() error{
		transport.OpBeginRedeemInvitationWithFactor: func() error {
			resp, err := tr.BeginRedeemInvitationWithFactor(ctx, &transport.BeginRedeemInvitationFactorRequest{TenantID: "acme", Token: "tok", Type: transport.FactorTypeFIDO2})
			if resp != nil {
				t.Errorf("BeginRedeemInvitationWithFactor response = %+v; want nil", resp)
			}
			return err
		},
		transport.OpRedeemInvitationWithFactor: func() error {
			resp, err := tr.RedeemInvitationWithFactor(ctx, &transport.RedeemInvitationFactorRequest{TenantID: "acme", Token: "tok"})
			if resp != nil {
				t.Errorf("RedeemInvitationWithFactor response = %+v; want nil", resp)
			}
			return err
		},
	}
	for op, call := range calls {
		t.Run(op, func(t *testing.T) {
			err := call()
			if !errors.Is(err, transport.ErrEmbeddedOnly) {
				t.Fatalf("%s error = %v; want transport.ErrEmbeddedOnly", op, err)
			}
			var eo *transport.EmbeddedOnlyError
			if !errors.As(err, &eo) || eo.Operation != op || eo.Transport != "quic" {
				t.Fatalf("%s error = %#v; want *EmbeddedOnlyError{Operation: %q, Transport: %q}", op, err, op, "quic")
			}
		})
	}
}
