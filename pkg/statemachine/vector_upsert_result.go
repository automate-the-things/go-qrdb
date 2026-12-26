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

	vectorStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// upsertCreatedData is the result data of an upsert apply that created the
// vector; an upsert that replaced one returns no data.
var upsertCreatedData = []byte{1}

// upsertResultData returns the result data of an upsert apply.
func upsertResultData(created bool) []byte {
	if created {
		return upsertCreatedData
	}
	return nil
}

// UpsertCreated reports whether the data of an upsert apply result says the
// vector was created (it did not exist when the command applied).
func UpsertCreated(data []byte) bool {
	return len(data) == 1 && data[0] == upsertCreatedData[0]
}

// vectorNotFound reports whether a vector read failed because no vector
// with the ID is stored.
func vectorNotFound(err error) bool {
	return errors.Is(err, vectorStorage.ErrVectorNotFound)
}
