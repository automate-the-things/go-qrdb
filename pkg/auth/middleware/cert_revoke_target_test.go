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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestCertRevokeTarget is the one statement of what a revocation targets,
// shared by AuthorizeCertRevoke and the embedded transport.
func TestCertRevokeTarget(t *testing.T) {
	res := &stubSerialResolver{owners: map[string]string{"s-acme": "acme"}}

	target, perm, err := CertRevokeTarget(context.Background(), "s-acme", res)
	if err != nil || target != "acme" || perm != permission.CertsRevoke {
		t.Errorf("owned serial = (%q, %q, %v); want acme, certs:revoke", target, perm, err)
	}

	target, perm, err = CertRevokeTarget(context.Background(), "unknown", res)
	if err != nil || target != tenantid.System || perm != permission.CertsRevokeCross {
		t.Errorf("unowned serial = (%q, %q, %v); want the system tenant, certs:revoke:cross", target, perm, err)
	}

	var unresolvable *CertSerialUnresolvableError
	if _, _, err := CertRevokeTarget(context.Background(), "s", nil); !errors.As(err, &unresolvable) {
		t.Errorf("nil resolver: err = %v; want *CertSerialUnresolvableError", err)
	}

	sentinel := errors.New("store is down")
	if _, _, err := CertRevokeTarget(context.Background(), "s", &stubSerialResolver{err: sentinel}); !errors.Is(err, sentinel) {
		t.Errorf("resolver error: err = %v; want it returned as-is", err)
	}
}
