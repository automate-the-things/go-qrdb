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

package statemachine

import (
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// indexManagerFailure turns an IndexManager create or drop error into the
// state machine's answer.
//
// An ownership refusal (go-qrdb#426) is a deterministic consequence of
// committed input, so it is encoded into the RESULT as an application error
// and the apply advances; every replica reaches the same refusal. Any other
// error is the manager failing and stays a StorageError, as it was.
func indexManagerFailure(op string, err error) (sm.Result, error) {
	var own *index.OwnershipError
	if errors.As(err, &own) {
		return sm.Result{Data: protocol.EncodeIndexOwnershipError(own.Name, own.Owner)}, nil
	}
	return sm.Result{}, &StorageError{Op: op, Inner: err}
}
