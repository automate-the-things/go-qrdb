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

package clienttrust

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestClusterCANotConfiguredError_Error(t *testing.T) {
	err := &ClusterCANotConfiguredError{}
	if !strings.Contains(err.Error(), "no cluster CA configured") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

func TestClusterCAUnavailableError_Error(t *testing.T) {
	t.Run("without an underlying error", func(t *testing.T) {
		err := &ClusterCAUnavailableError{}
		if !strings.Contains(err.Error(), "cluster CA certificate unavailable") {
			t.Errorf("unexpected message: %q", err.Error())
		}
		if strings.Contains(err.Error(), ":  ") {
			t.Errorf("expected no trailing separator with no underlying error, got %q", err.Error())
		}
	})

	t.Run("with an underlying error", func(t *testing.T) {
		cause := errors.New("barrier sealed")
		err := &ClusterCAUnavailableError{Err: cause}
		if !strings.Contains(err.Error(), "barrier sealed") {
			t.Errorf("expected the underlying cause in the message, got %q", err.Error())
		}
		if !errors.Is(err, cause) {
			t.Errorf("expected errors.Is to reach the underlying cause via Unwrap")
		}
		if got := err.Unwrap(); got != cause {
			t.Errorf("Unwrap() = %v, want %v", got, cause)
		}
	})
}

func TestKeyBUnavailableError_Error(t *testing.T) {
	t.Run("without an underlying error", func(t *testing.T) {
		err := &KeyBUnavailableError{Reason: "sealed"}
		if !strings.Contains(err.Error(), "Key B unavailable: sealed") {
			t.Errorf("unexpected message: %q", err.Error())
		}
		if err.Unwrap() != nil {
			t.Errorf("expected Unwrap() to be nil with no underlying error")
		}
	})

	t.Run("with an underlying error", func(t *testing.T) {
		cause := errors.New("decode failed")
		err := &KeyBUnavailableError{Reason: "corrupt record", Err: cause}
		if !strings.Contains(err.Error(), "corrupt record") || !strings.Contains(err.Error(), "decode failed") {
			t.Errorf("expected both the reason and the cause in the message, got %q", err.Error())
		}
		if !errors.Is(err, cause) {
			t.Errorf("expected errors.Is to reach the underlying cause via Unwrap")
		}
	})
}

func TestRefreshSupersededError_Error(t *testing.T) {
	err := &RefreshSupersededError{Err: context.DeadlineExceeded}
	if !strings.Contains(err.Error(), "superseded") || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
		t.Errorf("expected the cause and the supersession in the message, got %q", err.Error())
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected errors.Is to reach the bound that ran out via Unwrap")
	}
}

func TestIssuerNotTrustedError_Error(t *testing.T) {
	t.Run("without an underlying error", func(t *testing.T) {
		err := &IssuerNotTrustedError{TenantID: "acme"}
		if !strings.Contains(err.Error(), "tenant acme's registered CA") {
			t.Errorf("unexpected message: %q", err.Error())
		}
		if err.Unwrap() != nil {
			t.Errorf("expected Unwrap() to be nil with no underlying error")
		}
	})

	t.Run("with an underlying error", func(t *testing.T) {
		cause := errors.New("lookup failed")
		err := &IssuerNotTrustedError{TenantID: "acme", Err: cause}
		if !strings.Contains(err.Error(), "acme") || !strings.Contains(err.Error(), "lookup failed") {
			t.Errorf("expected both the tenant ID and the cause in the message, got %q", err.Error())
		}
		if !errors.Is(err, cause) {
			t.Errorf("expected errors.Is to reach the underlying cause via Unwrap")
		}
	})
}
