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

package main

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/wiring"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordSeparationPostureAtStart records the separation-of-duties posture the
// daemon resolves from configured in the replicated system record
// wiring.SeparationPostureKey, through kvSvc, the codec-free store the user
// and role records use, and emits one posture-change event to sink when the
// recorded posture differs or none is recorded (#1128). A record that cannot
// be read or written answers *wiring.SeparationPostureError, which refuses
// the start.
func recordSeparationPostureAtStart(ctx context.Context, kvSvc service.KVServicer, sink audit.AuditLogger, configured bool) error {
	_, err := wiring.RecordSeparationPosture(ctx, newKVServiceAdapter(kvSvc, nil, nil), sink, configured)
	return err
}
