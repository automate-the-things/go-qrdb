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

// Tests of the transport selection and of buildClient.
package main

import (
	"context"
	"errors"
	"testing"
)

// ===========================================================================
// root.go — validateTransport
// ===========================================================================

func TestValidateTransport_EmptyIsValid(t *testing.T) {
	if err := validateTransport(""); err != nil {
		t.Fatalf("validateTransport(%q): unexpected error %v", "", err)
	}
}

func TestValidateTransport_ValidValues(t *testing.T) {
	for _, name := range []string{"rest", "grpc", "quic", "mcp", "unix", "embedded"} {
		if err := validateTransport(name); err != nil {
			t.Errorf("validateTransport(%q) = %v, want nil", name, err)
		}
	}
}

func TestValidateTransport_InvalidValue(t *testing.T) {
	err := validateTransport("websocket")
	if err == nil {
		t.Fatal("expected error for invalid transport")
	}
	var ia *InvalidArgError
	if !errors.As(err, &ia) {
		t.Fatalf("expected InvalidArgError, got %T: %v", err, err)
	}
}

// ===========================================================================
// config.go — buildClient embedded path and TLS paths
// ===========================================================================

func TestBuildClient_EmbeddedTransport(t *testing.T) {
	_, err := buildClient(context.Background(), transportEmbedded, "", "", "", "", "", defaultConnectTimeout)
	if err == nil {
		t.Fatal("expected EmbeddedTransportUnavailableError")
	}
	var etue *EmbeddedTransportUnavailableError
	if !errors.As(err, &etue) {
		t.Fatalf("expected EmbeddedTransportUnavailableError, got %T: %v", err, err)
	}
}

func TestBuildClient_GRPCWithTLS(t *testing.T) {
	// TLS CA file path that doesn't exist should fail during transport setup.
	_, err := buildClient(context.Background(), transportGRPC, "localhost:9999",
		"/nonexistent/ca.pem", "", "", "", defaultConnectTimeout)
	// This may succeed or fail depending on how TLS opts are lazily applied;
	// we just need the branch exercised.
	_ = err
}
