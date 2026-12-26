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

package mcp

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// guardMCPAllowAuthorizer permits everything and counts calls. Carries no
// build constraint: tool_mapping_guard_test.go (codec_json && raft) and
// replica_forward_test.go (unconstrained) both construct it, so its method
// set must not straddle a build tag (see CLAUDE.md "Build constraints on
// test files").
type guardMCPAllowAuthorizer struct {
	calls int
}

func (a *guardMCPAllowAuthorizer) Authorize(context.Context, *auth.Identity, string, string) error {
	a.calls++
	return nil
}
