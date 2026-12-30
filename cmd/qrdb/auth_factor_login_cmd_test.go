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

//go:build !integration

// Tests of the auth factor commands, the login command and their output.
package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// auth.go — buildAddRequest, runAuthFactorAdd, runAuthFactorRotate,
// runAuthLogin
// ===========================================================================

func TestBuildAddRequest_EmptyType(t *testing.T) {
	f := &authFactorAddFlags{factorType: ""}
	_, err := buildAddRequest(0, f)
	if err == nil {
		t.Fatal("expected error for empty factorType")
	}
	var ifte *InvalidFactorTypeError
	if !errors.As(err, &ifte) {
		t.Fatalf("expected InvalidFactorTypeError, got %T: %v", err, err)
	}
}

func TestBuildAddRequest_MissingLabel(t *testing.T) {
	f := &authFactorAddFlags{factorType: "fido2", label: "", credentialHex: "deadbeef"}
	_, err := buildAddRequest(0, f)
	if err == nil {
		t.Fatal("expected error for missing label")
	}
	var mle *MissingLabelError
	if !errors.As(err, &mle) {
		t.Fatalf("expected MissingLabelError, got %T: %v", err, err)
	}
}

func TestBuildAddRequest_Success_FIDO2(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "fido2",
		label:         "my-key",
		credentialHex: "deadbeef",
		createdBy:     "admin",
	}
	req, err := buildAddRequest(42, f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.UserID != 42 || req.Type != "fido2" || req.Label != "my-key" {
		t.Fatalf("request = {UserID:%d Type:%q Label:%q}, want {42 fido2 my-key}", req.UserID, req.Type, req.Label)
	}
}

func TestBuildAddRequest_Success_PIV(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "piv",
		label:         "piv-card",
		credentialHex: "cafebabe",
		pivSlot:       "9a",
	}
	req, err := buildAddRequest(0, f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Type != "piv" {
		t.Fatalf("expected Type=piv, got %q", req.Type)
	}
}

func TestRunAuthFactorAdd_MissingUser(t *testing.T) {
	f := &authFactorAddFlags{user: ""}
	err := runAuthFactorAdd(context.Background(), f)
	if err == nil {
		t.Fatal("expected error for missing user")
	}
	var mue *MissingUserError
	if !errors.As(err, &mue) {
		t.Fatalf("expected MissingUserError, got %T: %v", err, err)
	}
}

func TestRunAuthFactorAdd_NoClient(t *testing.T) {
	// Use a valid userID but no client — should fail at userAuthFactorClient.
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	f := &authFactorAddFlags{
		user:          "1",
		factorType:    "fido2",
		label:         "key",
		credentialHex: "deadbeef",
	}
	err := runAuthFactorAdd(context.Background(), f)
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRotate_WithUserID(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	f := &authFactorAddFlags{
		user:          "42",
		factorType:    "piv",
		label:         "new-piv",
		credentialHex: "aabbccdd",
	}
	// The request is valid, so the failure comes from the missing client.
	if err := runAuthFactorRotate(context.Background(), "old-piv-id", f); err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRotate_InvalidUserID(t *testing.T) {
	f := &authFactorAddFlags{
		user:          "not-a-number",
		factorType:    "fido2",
		label:         "key",
		credentialHex: "deadbeef",
	}
	err := runAuthFactorRotate(context.Background(), "old-id", f)
	if err == nil {
		t.Fatal("expected error for invalid user ID in rotate")
	}
	var iue *InvalidUserIDError
	if !errors.As(err, &iue) {
		t.Fatalf("expected InvalidUserIDError, got %T: %v", err, err)
	}
}

func TestRunAuthFactorRotate_BuildRequestError(t *testing.T) {
	// buildAddRequest will fail because factorType is invalid.
	f := &authFactorAddFlags{factorType: "otp"}
	err := runAuthFactorRotate(context.Background(), "old-id", f)
	var ifte *InvalidFactorTypeError
	if !errors.As(err, &ifte) {
		t.Fatalf("expected InvalidFactorTypeError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_ValidMTLS_NoCert(t *testing.T) {
	// mtls method with no cert path → MissingCertPathError (before client call).
	err := runAuthLogin(context.Background(), "mtls", "", "")
	if err == nil {
		t.Fatal("expected error")
	}
	var mcp *MissingCertPathError
	if !errors.As(err, &mcp) {
		t.Fatalf("expected MissingCertPathError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_FIDO2_MissingHex(t *testing.T) {
	err := runAuthLogin(context.Background(), "fido2", "", "")
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_FIDO2_ValidHex_NoClient(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	err := runAuthLogin(context.Background(), "fido2", "", "deadbeef")
	// Should fail at userAuthFactorClient() since client is nil.
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

// ===========================================================================
// auth.go — auth factor relabel / login / remove without an ID or a client
// ===========================================================================

func TestRunAuthFactorRelabel_NoClient(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	err := runAuthFactorRelabel(context.Background(), "factor-1", "new-label")
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRemove_MissingID(t *testing.T) {
	err := runAuthFactorRemove(context.Background(), "", false)
	if err == nil {
		t.Fatal("expected error for empty factor ID")
	}
	var mfi *MissingFactorIDError
	if !errors.As(err, &mfi) {
		t.Fatalf("expected MissingFactorIDError, got %T: %v", err, err)
	}
}

func TestRunAuthFactorRemove_NoClient(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	err := runAuthFactorRemove(context.Background(), "factor-1", false)
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRotate_MissingID(t *testing.T) {
	err := runAuthFactorRotate(context.Background(), "", &authFactorAddFlags{factorType: "fido2"})
	if err == nil {
		t.Fatal("expected error for empty oldID")
	}
	var mfi *MissingFactorIDError
	if !errors.As(err, &mfi) {
		t.Fatalf("expected MissingFactorIDError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_EmptyMethod(t *testing.T) {
	err := runAuthLogin(context.Background(), "", "", "")
	if err == nil {
		t.Fatal("expected error for empty method")
	}
	var iam *InvalidAuthMethodError
	if !errors.As(err, &iam) {
		t.Fatalf("expected InvalidAuthMethodError, got %T: %v", err, err)
	}
}

// ===========================================================================
// auth.go — userAuthFactorClient with a mock transport
// ===========================================================================

func TestRunAuthFactorRotate_JSON(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatalf("newMockUserAuthFactorTransport: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("cl.Connect: %v", err)
	}
	defer func() { _ = cl.Close() }()

	oldClient := client
	client = cl
	defer func() { client = oldClient }()

	// Add factor first.
	addFlags := &authFactorAddFlags{
		user:          "1",
		factorType:    "piv",
		label:         "json-rotate",
		credentialHex: "aabb",
	}
	if err := runAuthFactorAdd(context.Background(), addFlags); err != nil {
		t.Fatalf("runAuthFactorAdd: %v", err)
	}

	resp, err := tr.ListAuthFactors(context.Background(), &transport.AuthFactorListRequest{UserID: 1})
	if err != nil || len(resp.Factors) == 0 {
		t.Skip("no factors to rotate")
	}

	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()
	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "json"

	rotateFlags := &authFactorAddFlags{
		factorType:    "piv",
		label:         "rotated-piv",
		credentialHex: "ccdd",
	}
	_ = runAuthFactorRotate(context.Background(), resp.Factors[0].ID, rotateFlags)
}

func TestRunAuthLogin_Table_JSON_YAML(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatalf("newMockUserAuthFactorTransport: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("cl.Connect: %v", err)
	}
	defer func() { _ = cl.Close() }()

	oldClient := client
	client = cl
	defer func() { client = oldClient }()

	// Add factor.
	_ = runAuthFactorAdd(context.Background(), &authFactorAddFlags{
		user:          "1",
		factorType:    "fido2",
		label:         "multi-format",
		credentialHex: "cafebabe",
	})

	old := outputWriter
	defer func() { outputWriter = old }()

	for _, fmt := range []string{"table", "json", "yaml"} {
		t.Run(fmt, func(t *testing.T) {
			var buf bytes.Buffer
			outputWriter = &buf
			outputFormat = fmt
			_ = runAuthLogin(context.Background(), "fido2", "", "cafebabe")
		})
	}
}

// ===========================================================================
// auth.go — printFactorList / printFactorRecord output formats
// ===========================================================================

func TestPrintFactorList_JSON(t *testing.T) {
	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()

	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "json"

	resp := &transport.AuthFactorListResponse{
		Factors: []transport.AuthFactorRecord{
			{ID: "f1", Type: "mtls", Label: "admin"},
		},
	}
	err := printFactorList(resp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "f1") {
		t.Fatalf("expected f1 in JSON output: %q", buf.String())
	}
}

func TestPrintFactorList_YAML(t *testing.T) {
	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()

	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "yaml"

	resp := &transport.AuthFactorListResponse{
		Factors: []transport.AuthFactorRecord{
			{ID: "f2", Type: "piv", Label: "piv-card"},
		},
	}
	err := printFactorList(resp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "f2") {
		t.Fatalf("expected f2 in YAML output: %q", buf.String())
	}
}

func TestPrintFactorList_EmptyList(t *testing.T) {
	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()

	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "table"

	if err := printFactorList(&transport.AuthFactorListResponse{FactorSetVersion: 7}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "ID") || !strings.Contains(out, "REVOKED_AT") {
		t.Fatalf("expected table headers in output: %q", out)
	}
	if !strings.Contains(out, "Factor set version: 7") {
		t.Fatalf("expected factor set version in output: %q", out)
	}
}

func TestPrintFactorRecord_JSON(t *testing.T) {
	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()

	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "json"

	factor := &transport.AuthFactorRecord{
		ID:   "factor-json",
		Type: "fido2",
	}
	err := printFactorRecord(factor)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), "factor-json") {
		t.Fatalf("expected factor-json in output: %q", buf.String())
	}
}

func TestPrintFactorRecord_YAML(t *testing.T) {
	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()

	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "yaml"

	factor := &transport.AuthFactorRecord{
		ID:   "factor-yaml",
		Type: "piv",
	}
	err := printFactorRecord(factor)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
