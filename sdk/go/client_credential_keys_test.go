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

// keysTransport carries the data-key verbs as well as the older ones.
type keysTransport struct {
	fullCredentialTransport
	transport.CredentialKeyClient
}

func TestClient_CredentialKeys(t *testing.T) {
	c, err := NewClient(keysTransport{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if ks, err := c.CredentialKeys(); err != nil || ks == nil {
		t.Fatalf("CredentialKeys = %v, %v; want the transport's surface", ks, err)
	}
}

func TestClient_CredentialKeys_TransportWithoutThem(t *testing.T) {
	c, err := NewClient(preLifecycleTransport{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ks, err := c.CredentialKeys()
	var capErr *transport.CapabilityUnsupportedError
	if ks != nil || !errors.As(err, &capErr) || !strings.Contains(capErr.Message, "credential key") {
		t.Fatalf("CredentialKeys = %v, %v; want a capability error naming the credential key", ks, err)
	}
	if _, err := c.Credentials().CredentialStrategy(context.Background()); err != nil {
		t.Fatalf("the older verbs stopped working: %v", err)
	}
}
