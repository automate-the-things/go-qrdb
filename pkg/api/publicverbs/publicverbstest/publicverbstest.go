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

// Package publicverbstest holds the one expected answer every transport's
// no-credential publicverbs.Table verbs must return, so the per-transport
// parity tests compare against the same fixture and a transport that
// answers differently fails.
package publicverbstest

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// WantHealth is the admin service's Health answer the parity servers are
// built with. Every field is non-zero, so a transport that drops or
// rewrites one fails CheckHealth.
var WantHealth = service.HealthStatus{Status: "ok", Leader: true, DiagnosticsDropped: 7}

// Admin wraps a package's admin double so Health returns WantHealth; every
// other method is the wrapped double's.
type Admin struct {
	service.AdminServicer
}

// Health returns a copy of WantHealth.
func (Admin) Health(context.Context) (*service.HealthStatus, error) {
	h := WantHealth
	return &h, nil
}

// CheckHealth fails t when the Health answer a transport decoded differs
// from WantHealth.
func CheckHealth(t testing.TB, transport string, got service.HealthStatus) {
	t.Helper()
	if got != WantHealth {
		t.Fatalf("%s Health with no credential = %+v, want %+v", transport, got, WantHealth)
	}
}
