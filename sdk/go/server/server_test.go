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

package server

import (
	"errors"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// TestWithAuditLogger_ReturnsServerOption verifies the SDK re-export produces
// a non-nil ServerOption usable at node construction.
func TestWithAuditLogger_ReturnsServerOption(t *testing.T) {
	opt := WithAuditLogger(sdk.NewAuditRingBuffer(8))
	if opt == nil {
		t.Fatal("WithAuditLogger returned nil ServerOption")
	}
}

// TestWithAuditLogger_NilLoggerStillBuildsOption verifies a nil sink is
// accepted at option construction; the node decides what a nil sink means.
func TestWithAuditLogger_NilLoggerStillBuildsOption(t *testing.T) {
	if WithAuditLogger(nil) == nil {
		t.Fatal("WithAuditLogger(nil) returned nil ServerOption")
	}
}

// TestCertProviderConflictError_MatchesThroughErrorsAs verifies the alias is
// the lifecycle type: errors.As through the re-export finds a wrapped value.
func TestCertProviderConflictError_MatchesThroughErrorsAs(t *testing.T) {
	wrapped := errors.Join(errors.New("boot"), &CertProviderConflictError{})
	var conflict *CertProviderConflictError
	if !errors.As(wrapped, &conflict) {
		t.Fatalf("errors.As(%v) found no *CertProviderConflictError", wrapped)
	}
	if conflict.Error() == "" {
		t.Fatal("CertProviderConflictError has an empty message")
	}
}
