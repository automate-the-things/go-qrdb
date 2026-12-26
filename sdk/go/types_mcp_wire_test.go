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

package sdk_test

import (
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// Compile-time: the MCP wire contract crosses the SDK boundary as aliases of
// pkg/api/mcp/wire, so an envelope built through the SDK is the one the
// server and the SDK's own MCP client read. A copy would fail these.
var (
	_ wire.Code                                             = sdk.MCPCodeNotFound
	_ *wire.ErrorEnvelope                                   = (*sdk.MCPErrorEnvelope)(nil)
	_ *wire.ErrorPayload                                    = (*sdk.MCPErrorPayload)(nil)
	_ func(string, sdk.MCPCode, string) *wire.ErrorEnvelope = sdk.NewMCPErrorEnvelope
	_ func(any) (*sdk.MCPErrorPayload, bool)                = sdk.DecodeMCPErrorPayload
)

// TestSDK_MCPCodes_AreTheWireCodes pins every re-exported code to the wire
// value and proves the SDK names all seventeen — a code added to the wire
// without an SDK name fails the count.
func TestSDK_MCPCodes_AreTheWireCodes(t *testing.T) {
	pairs := map[sdk.MCPCode]wire.Code{
		sdk.MCPCodeOK:                 wire.CodeOK,
		sdk.MCPCodeUnauthenticated:    wire.CodeUnauthenticated,
		sdk.MCPCodePermissionDenied:   wire.CodePermissionDenied,
		sdk.MCPCodeNotFound:           wire.CodeNotFound,
		sdk.MCPCodeUnavailable:        wire.CodeUnavailable,
		sdk.MCPCodeDeadlineExceeded:   wire.CodeDeadlineExceeded,
		sdk.MCPCodeResourceExhausted:  wire.CodeResourceExhausted,
		sdk.MCPCodeFailedPrecondition: wire.CodeFailedPrecondition,
		sdk.MCPCodeCanceled:           wire.CodeCanceled,
		sdk.MCPCodeInvalidArgument:    wire.CodeInvalidArgument,
		sdk.MCPCodeAlreadyExists:      wire.CodeAlreadyExists,
		sdk.MCPCodeUnimplemented:      wire.CodeUnimplemented,
		sdk.MCPCodeAborted:            wire.CodeAborted,
		sdk.MCPCodeOutOfRange:         wire.CodeOutOfRange,
		sdk.MCPCodeDataLoss:           wire.CodeDataLoss,
		sdk.MCPCodeUnknown:            wire.CodeUnknown,
		sdk.MCPCodeInternal:           wire.CodeInternal,
	}
	for sdkCode, wireCode := range pairs {
		if sdkCode != wireCode {
			t.Errorf("sdk %d != wire %d", sdkCode, wireCode)
		}
		if !sdkCode.Declared() {
			t.Errorf("%d is not a declared code", sdkCode)
		}
	}
	if got := len(sdk.MCPCodes()); got != len(pairs) {
		t.Fatalf("wire declares %d codes, the SDK names %d", got, len(pairs))
	}
}

// TestSDK_MCPErrorEnvelope_RoundTrips is the consumer behaviour: an envelope
// built with the SDK survives the JSON round trip an MCP client performs —
// StructuredContent arrives as a map, not the struct — and decodes back to
// the same classification. An absent envelope and an unknown code behave as
// the contract says.
func TestSDK_MCPErrorEnvelope_RoundTrips(t *testing.T) {
	env := sdk.NewMCPErrorEnvelope("xkms_get_cert", sdk.MCPCodeNotFound, "no certificate for serial")
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var structured any
	if err := json.Unmarshal(raw, &structured); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	payload, ok := sdk.DecodeMCPErrorPayload(structured)
	if !ok {
		t.Fatalf("envelope %s did not decode", raw)
	}
	if payload.Code != sdk.MCPCodeNotFound || payload.Status != "NOT_FOUND" ||
		payload.Tool != "xkms_get_cert" || payload.Message != "no certificate for serial" {
		t.Errorf("decoded %+v", payload)
	}

	if _, ok := sdk.DecodeMCPErrorPayload(map[string]any{"rows": 3}); ok {
		t.Error("a success payload decoded as an error envelope")
	}

	unknown, ok := sdk.DecodeMCPErrorPayload(map[string]any{"error": map[string]any{"code": -32050}})
	if !ok || unknown.Code.Declared() || unknown.Code.String() != "UNRECOGNIZED" {
		t.Errorf("an undeclared code must arrive as-is and undeclared, got %+v, %v", unknown, ok)
	}
}
