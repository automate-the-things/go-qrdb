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

import "github.com/jeremyhahn/go-qrdb/pkg/consistency"

// EntityCompare is a single precondition in an entity-typed transaction.
// It checks a field of the entity's key-value against a target value
// using the specified comparison operator.
type EntityCompare struct {
	// EntityType categorizes the entity.
	EntityType EntityType

	// ID is the entity's unique identifier within its type.
	ID string

	// Target selects which field to compare.
	Target CompareTarget

	// Result is the comparison operator.
	Result CompareResult

	// Value is the comparison operand when Target is CompareValue.
	Value []byte
}

// TransactionEntityOp is a single operation within an entity-typed transaction.
type TransactionEntityOp struct {
	// Type is the kind of operation: "put" or "delete".
	Type string

	// EntityType categorizes the entity.
	EntityType EntityType

	// ID is the entity's unique identifier within its type.
	ID string

	// Data is the entity payload for put operations. Ignored for deletes.
	Data []byte
}

// TransactionEntityRequest contains parameters for an entity-typed transaction.
type TransactionEntityRequest struct {
	// Compares is the set of preconditions to evaluate.
	Compares []EntityCompare

	// Success is the operations to execute when all compares pass.
	Success []TransactionEntityOp

	// Failure is the operations to execute when any compare fails.
	Failure []TransactionEntityOp

	// Consistency controls the read/write consistency level.
	Consistency consistency.Level

	// ShardID targets a specific shard. 0 uses the default shard.
	ShardID uint64
}

// TransactionEntityResponse holds the result of an entity-typed transaction.
type TransactionEntityResponse struct {
	// Succeeded is true when all preconditions passed and the success
	// operations were executed.
	Succeeded bool

	// Responses contains the raw response data from each executed operation.
	Responses [][]byte
}
