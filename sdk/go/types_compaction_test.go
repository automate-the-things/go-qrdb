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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

func TestCompactionPolicy_AssignsToAndFromPkgType(t *testing.T) {
	pkgPolicy := &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 10}

	var sdkPolicy *sdk.CompactionPolicy = pkgPolicy
	if sdkPolicy != pkgPolicy {
		t.Fatal("sdk.CompactionPolicy is not the same pointer as compaction.Policy")
	}

	var back *compaction.Policy = sdkPolicy
	if back.Mode != compaction.Revision || back.RetainRevisions != 10 {
		t.Fatalf("round trip changed the policy: %+v", back)
	}
}
