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

package sdk

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestWithSOPIN_IsTheTransportBinding(t *testing.T) {
	var _ *SOPINConflictError = (*transport.SOPINConflictError)(nil)
	var _ *SOPINRequiresTLSError = (*transport.SOPINRequiresTLSError)(nil)
	var _ *SOPINForeignHostError = (*transport.SOPINForeignHostError)(nil)
	var _ *BarrierSecretRequiresTLSError = (*transport.BarrierSecretRequiresTLSError)(nil)
	var _ *BarrierSecretForeignHostError = (*transport.BarrierSecretForeignHostError)(nil)
	var _ transport.BarrierSecretKind = BarrierSecretShare
	ctx, release, err := WithSOPIN(context.Background(), []byte("1234"))
	if err != nil {
		t.Fatalf("WithSOPIN: %v", err)
	}
	if pin, ok, err := transport.SOPINFromContext(ctx); err != nil || !ok || string(pin) != "1234" {
		t.Fatalf("the transports do not see the PIN sdk.WithSOPIN bound: %q, %v, %v", pin, ok, err)
	}
	release()
	if _, ok, _ := transport.SOPINFromContext(ctx); ok {
		t.Fatal("the PIN survived release")
	}
}
