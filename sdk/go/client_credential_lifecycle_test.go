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
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// preLifecycleTransport carries the credential verbs a transport had before
// the lifecycle verbs existed and nothing more. The embedded interface gives
// it the old CredentialClient method set; only CredentialStrategy is backed,
// which is all the test calls.
type preLifecycleTransport struct {
	plainTransport
	transport.CredentialClient
}

func (preLifecycleTransport) CredentialStrategy(context.Context) (*transport.CredentialStrategyResponse, error) {
	return &transport.CredentialStrategyResponse{Strategy: "kv"}, nil
}

// fullCredentialTransport carries the lifecycle verbs as well.
type fullCredentialTransport struct {
	preLifecycleTransport
	transport.CredentialLifecycleClient
}

func TestClient_CredentialLifecycle_OldTransportGetsTheCapabilityError(t *testing.T) {
	c, err := NewClient(preLifecycleTransport{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	resp, err := c.Credentials().CredentialStrategy(context.Background())
	if err != nil {
		t.Fatalf("Credentials().CredentialStrategy: %v", err)
	}
	if resp.Strategy != "kv" {
		t.Fatalf("strategy = %q, want kv", resp.Strategy)
	}

	var lc transport.CredentialLifecycleClient
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("CredentialLifecycle panicked: %v", r)
			}
		}()
		lc, err = c.CredentialLifecycle()
	}()
	if lc != nil {
		t.Fatalf("CredentialLifecycle returned %T, want nil", lc)
	}
	var capErr *transport.CapabilityUnsupportedError
	if !errors.As(err, &capErr) {
		t.Fatalf("CredentialLifecycle error = %v (%T), want *transport.CapabilityUnsupportedError", err, err)
	}
	if !strings.Contains(capErr.Message, "credential lifecycle") {
		t.Fatalf("capability message = %q, want it to name the credential lifecycle", capErr.Message)
	}
}

func TestClient_CredentialLifecycle_ServedWhenTheTransportCarriesIt(t *testing.T) {
	c, err := NewClient(fullCredentialTransport{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	lc, err := c.CredentialLifecycle()
	if err != nil {
		t.Fatalf("CredentialLifecycle: %v", err)
	}
	if lc == nil {
		t.Fatal("CredentialLifecycle returned nil with no error")
	}
}
