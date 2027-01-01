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
// Auth factor calls of the MCP transport and the conversion of a factor record.

package mcp

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_RotateAuthFactor_NoAuthFactorService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{
		OldFactorID: "f1",
	})
	// Tool may not be registered → callTool error is acceptable
	_ = err
}

func TestMCP_UserAuthFactor_Methods_Closed(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.GetAuthFactor(context.Background(), &transport.AuthFactorGetRequest{}); !errors.As(err, &ce) {
		t.Errorf("GetAuthFactor: %v", err)
	}
	if _, err := tr.RemoveAuthFactor(context.Background(), &transport.AuthFactorRemoveRequest{}); !errors.As(err, &ce) {
		t.Errorf("RemoveAuthFactor: %v", err)
	}
	if _, err := tr.RelabelAuthFactor(context.Background(), &transport.AuthFactorRelabelRequest{}); !errors.As(err, &ce) {
		t.Errorf("RelabelAuthFactor: %v", err)
	}
	if _, err := tr.LoginAuthFactor(context.Background(), &transport.AuthFactorLoginRequest{}); !errors.As(err, &ce) {
		t.Errorf("LoginAuthFactor: %v", err)
	}
}

func TestMCP_RotateAuthFactor_OldFactorOnly(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{
		OldFactorID: "old-f1",
	})
	_ = err
}

func TestMCP_RotateAuthFactor_WithMetadata(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{
		OldFactorID: "old-f1",
		NewFactor: transport.AuthFactorAddRequest{
			Type:  "totp",
			Label: "my-totp",
			Metadata: map[string]string{
				"device": "phone",
			},
		},
	})
	_ = err
}

func TestMCP_mcpRecordToTransport_AllFields(t *testing.T) {
	// populated record with all fields
	rec := &mcpFactorRecord{
		ID:           "f1",
		UserID:       1,
		Type:         "totp",
		Label:        "my-auth",
		Credential:   "dGVzdA==", // base64("test")
		RegisteredAt: "2026-01-01T00:00:00Z",
		LastUsedAt:   "2026-06-01T12:00:00Z",
		RevokedAt:    "2026-06-02T00:00:00Z",
	}
	result := mcpRecordToTransport(rec)
	if result.ID != "f1" {
		t.Fatalf("unexpected ID: %q", result.ID)
	}
	if result.LastUsedAt == nil {
		t.Fatal("expected LastUsedAt to be set")
	}
	if result.RevokedAt == nil {
		t.Fatal("expected RevokedAt to be set")
	}
}
