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
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"testing"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

func TestSDK_DelegationRefusals(t *testing.T) {
	if _, err := (sdk.DelegationGrant{Tenant: "acme", Principal: "billing"}).Extension(); !errors.As(err, new(*sdk.DelegationGrantError)) {
		t.Fatalf("an empty scope = %v, want *DelegationGrantError", err)
	}
	ext, err := sdk.DelegationGrant{Tenant: "acme", Principal: "billing", Scope: []string{"kv:get"}}.Extension()
	if err != nil {
		t.Fatalf("Extension: %v", err)
	}
	ext.Critical = false
	if _, found, err := sdk.DelegationFromCertificate(&x509.Certificate{Extensions: []pkix.Extension{ext}}); !found || !errors.As(err, new(*sdk.DelegationExtensionError)) {
		t.Fatalf("a non-critical extension: found=%v err=%v, want *DelegationExtensionError", found, err)
	}
	now := time.Now()
	long := &x509.Certificate{NotBefore: now, NotAfter: now.Add(sdk.DelegationMaxLifetime + time.Second)}
	if err := sdk.DelegationCheckLifetime(long); !errors.As(err, new(*sdk.DelegationLifetimeError)) {
		t.Fatalf("an over-long lifetime = %v, want *DelegationLifetimeError", err)
	}
	short := &x509.Certificate{NotBefore: now, NotAfter: now.Add(sdk.DelegationDefaultLifetime)}
	if err := sdk.DelegationCheckLifetime(short); err != nil {
		t.Fatalf("the default lifetime = %v, want nil", err)
	}
	if sdk.DelegationMaxScope < 1 {
		t.Fatalf("DelegationMaxScope = %d, want positive", sdk.DelegationMaxScope)
	}
}
