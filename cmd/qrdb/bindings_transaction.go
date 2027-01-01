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

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TransactionBinding exposes atomic compare-and-swap transaction
// operations to the Wails frontend. Execute takes the database it runs in
// first; empty names the connection's default database.
type TransactionBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewTransactionBinding creates a new TransactionBinding backed by the
// given connection.
func NewTransactionBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *TransactionBinding {
	return &TransactionBinding{logger: log, conn: conn}
}

// Execute atomically evaluates compares and executes the corresponding
// operation set. When all compares succeed, success ops are applied;
// otherwise failure ops are applied.
func (b *TransactionBinding) Execute(database string, req *transport.TransactionRequest) (*transport.TransactionResponse, error) {
	b.logger.Debug("Execute called")
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Execute failed", "error", err)
		return nil, err
	}
	resp, err := cl.Transaction().ExecuteTransaction(context.Background(), req)
	if err != nil {
		b.logger.Error("Execute failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Execute completed")
	return resp, nil
}
