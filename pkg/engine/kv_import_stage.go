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

package engine

import (
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// handleImportStage processes an OpImportStage command on the KV engine.
//
// Every staged record is bound to its session's lease, so that revoking or
// expiring the lease reclaims it (handleImportStage in mvcc_import_stage.go,
// pebbleHandleImportStage in pkg/store). The KV engine keeps no leases -- it
// is the file and objstore backends' engine, and lifecycle.NewLocalEngine
// hands it no lessor -- so it answers exactly as those handlers answer when
// built without a lessor: a well-formed command is refused with
// *statemachine.ServiceNotConfiguredError naming "lease", and nothing is
// written. A record staged here could never be reclaimed.
//
// A malformed payload is a decode error, as it is in those handlers.
func (e *KVEngine) handleImportStage(payload []byte) (sm.Result, error) {
	if _, err := protocol.DecodeImportStage(payload); err != nil {
		return sm.Result{}, err
	}
	return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil
}
