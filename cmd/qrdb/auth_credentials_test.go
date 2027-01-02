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

// Tests of the credentials and lookup keys built from the auth flags.
package main

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

// ===========================================================================
// auth.go — credentialAndMetadata / loadCertCredentialAndMetadata /
// buildLoginLookupKey
// ===========================================================================

func TestCredentialAndMetadata_MTLS_MissingCert(t *testing.T) {
	f := &authFactorAddFlags{factorType: "mtls", certPath: ""}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected MissingCertPathError")
	}
	var mcp *MissingCertPathError
	if !errors.As(err, &mcp) {
		t.Fatalf("expected MissingCertPathError, got %T: %v", err, err)
	}
}

func TestCredentialAndMetadata_MTLS_CertReadError(t *testing.T) {
	f := &authFactorAddFlags{factorType: "mtls", certPath: "/nonexistent/cert.pem"}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected CertReadError")
	}
	var cre *CertReadError
	if !errors.As(err, &cre) {
		t.Fatalf("expected CertReadError, got %T: %v", err, err)
	}
}

func TestCredentialAndMetadata_FIDO2_MissingHex(t *testing.T) {
	f := &authFactorAddFlags{factorType: "fido2", credentialHex: ""}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected MissingCredentialError")
	}
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
	if mc.Type != "fido2" {
		t.Fatalf("expected Type fido2, got %q", mc.Type)
	}
}

func TestCredentialAndMetadata_FIDO2_InvalidHex(t *testing.T) {
	f := &authFactorAddFlags{factorType: "fido2", credentialHex: "ZZZZ"}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected InvalidCredentialHexError")
	}
	var iche *InvalidCredentialHexError
	if !errors.As(err, &iche) {
		t.Fatalf("expected InvalidCredentialHexError, got %T: %v", err, err)
	}
}

func TestCredentialAndMetadata_FIDO2_ValidHex(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "fido2",
		credentialHex: "deadbeef",
		fido2Device:   "yubikey",
	}
	cred, meta, err := credentialAndMetadata(f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cred) == 0 {
		t.Fatal("expected non-empty credential bytes")
	}
	if meta["device_id"] != "yubikey" {
		t.Fatalf("expected device_id=yubikey, got %q", meta["device_id"])
	}
}

func TestCredentialAndMetadata_FIDO2_ValidHex_NoDevice(t *testing.T) {
	f := &authFactorAddFlags{factorType: "fido2", credentialHex: "cafe"}
	cred, meta, err := credentialAndMetadata(f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(cred, []byte{0xca, 0xfe}) {
		t.Fatalf("credential = %x, want cafe", cred)
	}
	if _, ok := meta["device_id"]; ok {
		t.Fatalf("device_id set without --fido2-device: %v", meta)
	}
}

func TestCredentialAndMetadata_PIV_MissingHex(t *testing.T) {
	f := &authFactorAddFlags{factorType: "piv", credentialHex: ""}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected MissingCredentialError for piv")
	}
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
	if mc.Type != "piv" {
		t.Fatalf("expected Type piv, got %q", mc.Type)
	}
}

func TestCredentialAndMetadata_PIV_ValidHex_WithReaderAndSlot(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "piv",
		credentialHex: "aabbccdd",
		pivReader:     "Yubico YubiKey",
		pivSlot:       "9a",
	}
	cred, meta, err := credentialAndMetadata(f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cred) == 0 {
		t.Fatal("expected non-empty credential bytes")
	}
	if meta["reader"] != "Yubico YubiKey" {
		t.Fatalf("expected reader metadata, got %q", meta["reader"])
	}
	if meta["slot"] != "9a" {
		t.Fatalf("expected slot metadata, got %q", meta["slot"])
	}
}

func TestCredentialAndMetadata_PIV_InvalidHex(t *testing.T) {
	f := &authFactorAddFlags{factorType: "piv", credentialHex: "ZZZZ"}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected InvalidCredentialHexError for piv")
	}
	var iche *InvalidCredentialHexError
	if !errors.As(err, &iche) {
		t.Fatalf("expected InvalidCredentialHexError, got %T: %v", err, err)
	}
}

func TestCredentialAndMetadata_InvalidType(t *testing.T) {
	f := &authFactorAddFlags{factorType: "unknown"}
	_, _, err := credentialAndMetadata(f)
	if err == nil {
		t.Fatal("expected InvalidFactorTypeError")
	}
	var ifte *InvalidFactorTypeError
	if !errors.As(err, &ifte) {
		t.Fatalf("expected InvalidFactorTypeError, got %T: %v", err, err)
	}
}

func TestLoadCertCredentialAndMetadata_NotPEM(t *testing.T) {
	tmpFile := t.TempDir() + "/bad.pem"
	if err := os.WriteFile(tmpFile, []byte("not-pem-data"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, _, err := loadCertCredentialAndMetadata(tmpFile)
	if err == nil {
		t.Fatal("expected CertReadError for non-PEM data")
	}
	var cre *CertReadError
	if !errors.As(err, &cre) {
		t.Fatalf("expected CertReadError, got %T: %v", err, err)
	}
}

func TestBuildLoginLookupKey_FIDO2_MissingHex(t *testing.T) {
	_, err := buildLoginLookupKey("fido2", "", "")
	if err == nil {
		t.Fatal("expected MissingCredentialError")
	}
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
}

func TestBuildLoginLookupKey_PIV_MissingHex(t *testing.T) {
	_, err := buildLoginLookupKey("piv", "", "")
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
	if mc.Type != "piv" {
		t.Fatalf("MissingCredentialError.Type = %q, want piv", mc.Type)
	}
}

func TestBuildLoginLookupKey_FIDO2_InvalidHex(t *testing.T) {
	_, err := buildLoginLookupKey("fido2", "", "ZZZZ")
	if err == nil {
		t.Fatal("expected InvalidCredentialHexError")
	}
	var iche *InvalidCredentialHexError
	if !errors.As(err, &iche) {
		t.Fatalf("expected InvalidCredentialHexError, got %T: %v", err, err)
	}
}

func TestBuildLoginLookupKey_UnknownMethod(t *testing.T) {
	_, err := buildLoginLookupKey("otp", "", "")
	if err == nil {
		t.Fatal("expected InvalidAuthMethodError for unknown method")
	}
	var iam *InvalidAuthMethodError
	if !errors.As(err, &iam) {
		t.Fatalf("expected InvalidAuthMethodError, got %T: %v", err, err)
	}
}

// ===========================================================================
// loadCertCredentialAndMetadata — valid certificate
// ===========================================================================

func TestLoadCertCredentialAndMetadata_ValidPEM(t *testing.T) {
	// Generate a real self-signed certificate in-process using Go's
	// crypto library so the cert is always valid regardless of platform.
	certPEM := generateSelfSignedCertPEM(t)

	tmpFile := t.TempDir() + "/test.pem"
	if err := os.WriteFile(tmpFile, certPEM, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cred, meta, err := loadCertCredentialAndMetadata(tmpFile)
	if err != nil {
		t.Fatalf("loadCertCredentialAndMetadata: %v", err)
	}

	if len(cred) != 32 {
		t.Fatalf("expected 32-byte SHA-256 hash, got %d bytes", len(cred))
	}
	if meta["cert_fingerprint"] == "" {
		t.Fatal("expected cert_fingerprint in metadata")
	}
	if meta["cert_cn"] == "" {
		t.Fatal("expected cert_cn in metadata")
	}
}
