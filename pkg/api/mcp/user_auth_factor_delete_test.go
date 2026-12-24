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

//go:build codec_json && raft

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestHandleUserAuthFactorDeleteTool_Success(t *testing.T) {
	svc := newCovMockUserAuthFactorSvc()
	var gotID string
	var gotForce bool
	svc.deleteFn = func(_ context.Context, factorID string, force bool) error {
		gotID, gotForce = factorID, force
		return nil
	}
	req := buildCallToolRequest(t, "qrdb_user_authfactor_delete", map[string]any{
		"factor_id": "f-001", "force": true,
	})
	result, err := handleUserAuthFactorDeleteTool(svc)(context.Background(), req)
	if err != nil || result.IsError {
		t.Fatalf("unexpected failure: err=%v result=%+v", err, result)
	}
	var out map[string]string
	text := result.Content[0].(mcp.TextContent).Text
	if err := json.Unmarshal([]byte(text), &out); err != nil || out["status"] != "deleted" || out["factor_id"] != "f-001" {
		t.Fatalf("result = %s (%v), want status deleted for f-001", text, err)
	}
	if gotID != "f-001" || !gotForce {
		t.Fatalf("service saw (%q, %v), want (f-001, true)", gotID, gotForce)
	}
}

func TestHandleUserAuthFactorDeleteTool_MissingID(t *testing.T) {
	called := false
	svc := newCovMockUserAuthFactorSvc()
	svc.deleteFn = func(context.Context, string, bool) error { called = true; return nil }
	req := buildCallToolRequest(t, "qrdb_user_authfactor_delete", map[string]any{})
	result, err := handleUserAuthFactorDeleteTool(svc)(context.Background(), req)
	if err != nil || !result.IsError {
		t.Fatalf("expected an error result, got err=%v result=%+v", err, result)
	}
	if called {
		t.Fatal("service called without a factor id")
	}
}

func TestHandleUserAuthFactorDeleteTool_ServiceError(t *testing.T) {
	svc := newCovMockUserAuthFactorSvc()
	svc.deleteFn = func(context.Context, string, bool) error {
		return &auth.FactorRevokedError{FactorID: "f"}
	}
	req := buildCallToolRequest(t, "qrdb_user_authfactor_delete", map[string]any{"factor_id": "f"})
	_, err := handleUserAuthFactorDeleteTool(svc)(context.Background(), req)
	var te *ToolError
	if !errors.As(err, &te) || te.Tool != "qrdb_user_authfactor_delete" {
		t.Fatalf("want ToolError for qrdb_user_authfactor_delete, got %T %v", err, err)
	}
	if !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("want ErrFactorRevoked in chain, got %v", err)
	}
}
