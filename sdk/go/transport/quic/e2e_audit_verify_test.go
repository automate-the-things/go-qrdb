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
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestE2E_VerifyChain_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("audit.VerifyChain", func(_ []byte) (uint16, []byte) {
		b, _ := json.Marshal(map[string]any{
			"verified": true,
			"files":    2,
			"records":  10,
			"genesis":  true,
		})
		return wire.StatusOK, b
	})

	result, err := tr.VerifyChain(context.Background())
	if err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	if !result.Verified || result.Files != 2 || result.Records != 10 {
		t.Fatalf("result = %+v", result)
	}
}

// TestE2E_VerifyChain_ChainBroken asserts a tamper verdict decodes as a
// successful result, not an error.
func TestE2E_VerifyChain_ChainBroken(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("audit.VerifyChain", func(_ []byte) (uint16, []byte) {
		b, _ := json.Marshal(map[string]any{
			"verified": false,
			"reason":   "audit: chain broken at index 3",
			"files":    1,
			"records":  3,
		})
		return wire.StatusOK, b
	})

	result, err := tr.VerifyChain(context.Background())
	if err != nil {
		t.Fatalf("expected a successful result carrying the verdict, got error: %v", err)
	}
	if result.Verified {
		t.Error("expected Verified=false")
	}
	if result.Reason == "" {
		t.Error("expected a non-empty Reason")
	}
}

// TestE2E_VerifyChain_UnsupportedIsNotImplemented pins that an unsupported
// verification backend surfaces as transport.NotImplementedError over QUIC,
// matching REST's 501 special case and gRPC's codes.Unimplemented special
// case in their own VerifyChain client methods -- not the generic
// transport.CapabilityUnsupportedError typedWireErrors reconstitutes for
// every other StatusUnimplemented verb.
func TestE2E_VerifyChain_UnsupportedIsNotImplemented(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("audit.VerifyChain", func(_ []byte) (uint16, []byte) {
		return wire.StatusUnimplemented, []byte("audit: verification not supported by this backend")
	})

	_, err := tr.VerifyChain(context.Background())
	if err == nil {
		t.Fatal("expected an error for an unsupported verification backend")
	}
	var notImplemented *transport.NotImplementedError
	if !errors.As(err, &notImplemented) {
		t.Fatalf("err = %v (%T), want *transport.NotImplementedError", err, err)
	}
}
