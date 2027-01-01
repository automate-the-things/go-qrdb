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

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// The holder authority follows the node's auth.audit_failure_policy; an
// absent value is the secure default, fail-closed.
func TestWithHolderInfra_CarriesTheAuditPosture(t *testing.T) {
	n := &Node{}
	for value, want := range map[string]audit.FailurePolicy{
		"":            audit.FailClosed,
		"fail-open":   audit.FailOpen,
		"fail-closed": audit.FailClosed,
	} {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Auth.AuditFailurePolicy = value
		infra, err := n.withHolderInfra(lifecycle.Infra{}, cfg, nil)
		if err != nil {
			t.Fatalf("policy %q: %v", value, err)
		}
		if infra.AuditFailurePolicy != want {
			t.Fatalf("policy %q = %v, want %v", value, infra.AuditFailurePolicy, want)
		}
	}
}

// An unrecognised auth.audit_failure_policy refuses the graph, as it refuses
// qrdbd's start, rather than resolving to either posture: the sealed window's
// holder authority is built before the authorization middleware parses it.
func TestWithHolderInfra_RefusesAnUnrecognisedPosture(t *testing.T) {
	n := &Node{}
	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.AuditFailurePolicy = "fail_open"
	_, err := n.withHolderInfra(lifecycle.Infra{}, cfg, nil)
	var invalid *audit.InvalidFailurePolicyError
	if !errors.As(err, &invalid) || invalid.Value != "fail_open" {
		t.Fatalf("policy %q = %v, want InvalidFailurePolicyError", cfg.Auth.AuditFailurePolicy, err)
	}
	if _, err := n.buildSealServices(context.Background(), lifecycle.Infra{}, cfg, nil); !errors.As(err, &invalid) {
		t.Fatalf("the sealed-window graph under policy %q = %v, want InvalidFailurePolicyError", cfg.Auth.AuditFailurePolicy, err)
	}
	if _, err := n.buildServices(context.Background(), lifecycle.Infra{}, cfg, nil); !errors.As(err, &invalid) {
		t.Fatalf("the full graph under policy %q = %v, want InvalidFailurePolicyError", cfg.Auth.AuditFailurePolicy, err)
	}
}
