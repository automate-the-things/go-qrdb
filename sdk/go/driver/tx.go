//go:build qrdb_sql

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

package driver

import (
	"context"
	"database/sql/driver"
	"sync/atomic"
)

// Compile-time interface assertion.
var _ driver.Tx = (*embeddedTx)(nil)

// embeddedTx implements driver.Tx for embedded connections by issuing
// COMMIT/ROLLBACK SQL statements to the GMS engine.
type embeddedTx struct {
	conn *embeddedConn
	done atomic.Bool
}

// Commit commits the transaction by issuing a COMMIT statement.
func (tx *embeddedTx) Commit() error {
	if !tx.done.CompareAndSwap(false, true) {
		return &TxDoneError{}
	}
	tx.conn.inTx.Store(false)
	return tx.execTxStmt("COMMIT")
}

// Rollback aborts the transaction by issuing a ROLLBACK statement.
func (tx *embeddedTx) Rollback() error {
	if !tx.done.CompareAndSwap(false, true) {
		return &TxDoneError{}
	}
	tx.conn.inTx.Store(false)
	return tx.execTxStmt("ROLLBACK")
}

// execTxStmt executes a transaction control statement (COMMIT or ROLLBACK)
// on the connection's own session, so the engine applies it to the
// transaction that BeginTx started rather than to a fresh one.
func (tx *embeddedTx) execTxStmt(query string) error {
	_, err := tx.conn.execInternal(context.Background(), query)
	return err
}

// networkTx is a no-op transaction for network connections.
// Network mode currently uses auto-commit semantics.
type networkTx struct {
	done atomic.Bool
}

// Compile-time interface assertion.
var _ driver.Tx = (*networkTx)(nil)

// Commit is a no-op for network transactions (auto-commit).
func (tx *networkTx) Commit() error {
	if !tx.done.CompareAndSwap(false, true) {
		return &TxDoneError{}
	}
	return nil
}

// Rollback is a no-op for network transactions (auto-commit).
func (tx *networkTx) Rollback() error {
	if !tx.done.CompareAndSwap(false, true) {
		return &TxDoneError{}
	}
	return nil
}
