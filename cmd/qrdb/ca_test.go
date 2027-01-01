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

package main

import (
	"strings"
	"testing"
)

// TestCAInfoCmd_HelpDoesNotOverpromise guards against re-introducing the
// misleading "Show CA metadata (DN, fingerprint, validity)" description:
// "ca info" is currently an alias for "ca list" (it renders the
// issued-certificate table), because standalone root-CA introspection is
// not yet exposed through the SDK CertClient contract on any transport
// (see the newCACmd doc comment in ca.go). Its help text must say so.
func TestCAInfoCmd_HelpDoesNotOverpromise(t *testing.T) {
	cmd := newCAInfoCmd()
	if strings.Contains(cmd.Short, "DN, fingerprint, validity") {
		t.Errorf("ca info Short must not advertise standalone CA metadata it does not deliver, got: %q", cmd.Short)
	}
	if !strings.Contains(cmd.Short, "alias") {
		t.Errorf("ca info Short should document that it is an alias for \"list\", got: %q", cmd.Short)
	}
	if cmd.Use != "info" {
		t.Errorf("expected Use=info, got %q", cmd.Use)
	}
}

// TestCABundleCmd_HelpDoesNotOverpromise guards against re-introducing the
// misleading "Print the active CA bundle (CA + chain)" description: "ca
// bundle" is currently an alias for "ca list" (it renders the
// issued-certificate table), because a standalone CA+chain bundle export
// is not yet exposed through the SDK CertClient contract on any transport
// (see the newCACmd doc comment in ca.go). Its help text must say so.
func TestCABundleCmd_HelpDoesNotOverpromise(t *testing.T) {
	cmd := newCABundleCmd()
	if strings.Contains(cmd.Short, "CA + chain") {
		t.Errorf("ca bundle Short must not advertise a standalone CA+chain bundle it does not deliver, got: %q", cmd.Short)
	}
	if !strings.Contains(cmd.Short, "alias") {
		t.Errorf("ca bundle Short should document that it is an alias for \"list\", got: %q", cmd.Short)
	}
	if cmd.Use != "bundle" {
		t.Errorf("expected Use=bundle, got %q", cmd.Use)
	}
}

// TestNewCACmd_GroupHelpDoesNotOverpromise guards against re-introducing
// the misleading group-level Long description for the "ca" command group.
func TestNewCACmd_GroupHelpDoesNotOverpromise(t *testing.T) {
	cmd := newCACmd()
	if strings.Contains(cmd.Long, "DN, fingerprint, validity") {
		t.Errorf("ca group Long must not advertise standalone CA metadata info does not deliver, got: %q", cmd.Long)
	}
	if strings.Contains(cmd.Long, "CA + chain") {
		t.Errorf("ca group Long must not advertise a standalone CA+chain bundle export, got: %q", cmd.Long)
	}
}
