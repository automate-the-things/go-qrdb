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

package service

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
)

func TestLogFeatureNotActiveError_NamesTenantAndShard(t *testing.T) {
	msg := (&LogFeatureNotActiveError{TenantID: "acme", ShardID: 7, Feature: featuregate.VerifiableLog}).Error()
	for _, want := range []string{`"acme"`, "shard 7", "verifiable-log on"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestLogFeatureNotActiveError_NamesKeyFeature(t *testing.T) {
	msg := (&LogFeatureNotActiveError{TenantID: "acme", ShardID: 7, Feature: featuregate.VerifiableLogKeys}).Error()
	for _, want := range []string{`"acme"`, "shard 7", "verifiable-log-keys on"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestBarrierStoreUnavailableError_NamesTheStore(t *testing.T) {
	msg := (&BarrierStoreUnavailableError{TenantID: "vault"}).Error()
	for _, want := range []string{`"vault"`, "barrier tenant", "not reachable"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestLogFeatureNotActiveError_SystemTenant(t *testing.T) {
	msg := (&LogFeatureNotActiveError{}).Error()
	if !strings.Contains(msg, `""`) || !strings.Contains(msg, "shard 0") {
		t.Errorf("Error() = %q, want the empty tenant and shard 0 named", msg)
	}
}
