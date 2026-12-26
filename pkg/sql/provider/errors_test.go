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

package provider

import (
	"errors"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestDatabaseNotFoundError(t *testing.T) {
	err := &DatabaseNotFoundError{Name: "mydb"}
	assert.Equal(t, "provider: database not found: mydb", err.Error())
}

func TestDatabaseNotFoundError_EmptyName(t *testing.T) {
	err := &DatabaseNotFoundError{Name: ""}
	assert.Equal(t, "provider: database not found: ", err.Error())
}

func TestInvalidKeyError(t *testing.T) {
	err := &InvalidKeyError{Key: "bad\x00key"}
	assert.Equal(t, "provider: invalid key: bad\x00key", err.Error())
}

func TestInvalidKeyError_EmptyKey(t *testing.T) {
	err := &InvalidKeyError{Key: ""}
	assert.Equal(t, "provider: invalid key: ", err.Error())
}

func TestInvalidValueError(t *testing.T) {
	err := &InvalidValueError{Reason: "too large"}
	assert.Equal(t, "provider: invalid value: too large", err.Error())
}

func TestInvalidValueError_EmptyReason(t *testing.T) {
	err := &InvalidValueError{Reason: ""}
	assert.Equal(t, "provider: invalid value: ", err.Error())
}

// ---------------------------------------------------------------------------
// CreateDatabaseError tests
// ---------------------------------------------------------------------------

func TestCreateDatabaseError(t *testing.T) {
	inner := errors.New("already exists")
	err := &CreateDatabaseError{Name: "mydb", Err: inner}
	assert.Equal(t, "provider: create database failed: mydb: already exists", err.Error())
}

func TestCreateDatabaseError_Unwrap(t *testing.T) {
	inner := errors.New("underlying error")
	err := &CreateDatabaseError{Name: "mydb", Err: inner}
	assert.ErrorIs(t, err, inner)
}

func TestCreateDatabaseError_EmptyName(t *testing.T) {
	inner := errors.New("fail")
	err := &CreateDatabaseError{Name: "", Err: inner}
	assert.Equal(t, "provider: create database failed: : fail", err.Error())
}

// ---------------------------------------------------------------------------
// DropDatabaseError tests
// ---------------------------------------------------------------------------

func TestDropDatabaseError(t *testing.T) {
	inner := errors.New("not found")
	err := &DropDatabaseError{Name: "mydb", Err: inner}
	assert.Equal(t, "provider: drop database failed: mydb: not found", err.Error())
}

func TestDropDatabaseError_Unwrap(t *testing.T) {
	inner := errors.New("underlying error")
	err := &DropDatabaseError{Name: "mydb", Err: inner}
	assert.ErrorIs(t, err, inner)
}

func TestDropDatabaseError_EmptyName(t *testing.T) {
	inner := errors.New("fail")
	err := &DropDatabaseError{Name: "", Err: inner}
	assert.Equal(t, "provider: drop database failed: : fail", err.Error())
}

// ---------------------------------------------------------------------------
// MutableOperationNotSupportedError tests
// ---------------------------------------------------------------------------

func TestMutableOperationNotSupportedError(t *testing.T) {
	err := &MutableOperationNotSupportedError{Operation: "CREATE DATABASE"}
	assert.Equal(t, "provider: CREATE DATABASE not supported without database manager", err.Error())
}

func TestMutableOperationNotSupportedError_DropDatabase(t *testing.T) {
	err := &MutableOperationNotSupportedError{Operation: "DROP DATABASE"}
	assert.Equal(t, "provider: DROP DATABASE not supported without database manager", err.Error())
}

func TestMutableOperationNotSupportedError_EmptyOperation(t *testing.T) {
	err := &MutableOperationNotSupportedError{Operation: ""}
	assert.Equal(t, "provider:  not supported without database manager", err.Error())
}

// TestErrorsImplementErrorInterface verifies that all error types satisfy
// the error interface.
func TestErrorsImplementErrorInterface(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"DatabaseNotFoundError", &DatabaseNotFoundError{Name: "db"}},
		{"InvalidKeyError", &InvalidKeyError{Key: "k"}},
		{"InvalidValueError", &InvalidValueError{Reason: "r"}},
		{"CreateDatabaseError", &CreateDatabaseError{Name: "db", Err: errors.New("e")}},
		{"DropDatabaseError", &DropDatabaseError{Name: "db", Err: errors.New("e")}},
		{"MutableOperationNotSupportedError", &MutableOperationNotSupportedError{Operation: "op"}},
		{"IndexLookupError", &IndexLookupError{IndexName: "idx", Err: errors.New("e")}},
		{"RangeTranslationError", &RangeTranslationError{Reason: "bad range"}},
		{"UnsupportedRangeTypeError", &UnsupportedRangeTypeError{RangeType: "99"}},
		{"RelationalCatalogUnavailableError", &RelationalCatalogUnavailableError{Operation: "CREATE TABLE"}},
		{"TableServiceUnavailableError", &TableServiceUnavailableError{Table: "t"}},
		{"GeneratedColumnUnsupportedError", &GeneratedColumnUnsupportedError{Column: "c"}},
		{"ColumnOrderUnsupportedError", &ColumnOrderUnsupportedError{Table: "t", Column: "c"}},
		{"RewriteRequiredError", &RewriteRequiredError{Table: "t", Column: "c", Operation: "DROP COLUMN"}},
		{"RewriteRequiresColumnError", &RewriteRequiresColumnError{Table: "t"}},
		{"RewriteJournalMissingTargetError", &RewriteJournalMissingTargetError{Database: "db", Name: "t"}},
		{"RewriteColumnNotFoundError", &RewriteColumnNotFoundError{Column: "c"}},
		{"RewriteColumnMismatchError", &RewriteColumnMismatchError{Database: "db", Name: "t"}},
		{"RowRewriteError", &RowRewriteError{Key: "k", Err: errors.New("e")}},
		{"PrimaryKeyRewriteUnsupportedError", &PrimaryKeyRewriteUnsupportedError{Table: "t"}},
		{"IndexNoColumnsError", &IndexNoColumnsError{Index: "idx"}},
		{"ColumnNotFoundOnTableError", &ColumnNotFoundOnTableError{Table: "t", Column: "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.NotEmpty(t, tt.err.Error())
		})
	}
}

// TestNewRelationalErrors_Unwrap verifies Unwrap on every new error type
// that wraps another error.
func TestNewRelationalErrors_Unwrap(t *testing.T) {
	inner := errors.New("underlying")
	assert.ErrorIs(t, &RowRewriteError{Key: "k", Err: inner}, inner)
}

// ---------------------------------------------------------------------------
// IndexLookupError
// ---------------------------------------------------------------------------

func TestIndexLookupError(t *testing.T) {
	inner := errors.New("timeout")
	err := &IndexLookupError{IndexName: "users.Email", Err: inner}
	assert.Equal(t, "provider: index lookup failed: users.Email: timeout", err.Error())
}

func TestIndexLookupError_Unwrap(t *testing.T) {
	inner := errors.New("timeout")
	err := &IndexLookupError{IndexName: "idx", Err: inner}
	assert.ErrorIs(t, err, inner)
}

func TestIndexLookupError_EmptyIndexName(t *testing.T) {
	inner := errors.New("fail")
	err := &IndexLookupError{IndexName: "", Err: inner}
	assert.Equal(t, "provider: index lookup failed: : fail", err.Error())
}

// ---------------------------------------------------------------------------
// RangeTranslationError
// ---------------------------------------------------------------------------

func TestRangeTranslationError(t *testing.T) {
	err := &RangeTranslationError{Reason: "unsupported range type *provider.badRange"}
	assert.Equal(t, "provider: range translation failed: unsupported range type *provider.badRange", err.Error())
}

func TestRangeTranslationError_EmptyReason(t *testing.T) {
	err := &RangeTranslationError{Reason: ""}
	assert.Equal(t, "provider: range translation failed: ", err.Error())
}

// ---------------------------------------------------------------------------
// UnsupportedRangeTypeError
// ---------------------------------------------------------------------------

func TestUnsupportedRangeTypeError(t *testing.T) {
	err := &UnsupportedRangeTypeError{RangeType: "99"}
	assert.Equal(t, "provider: unsupported range type: 99", err.Error())
}

func TestUnsupportedRangeTypeError_Named(t *testing.T) {
	err := &UnsupportedRangeTypeError{RangeType: "RangeType_Invalid"}
	assert.Equal(t, "provider: unsupported range type: RangeType_Invalid", err.Error())
}

// TestAutoIncrementUnavailableError_IsNoAutoIncrementCol pins that a table
// with no AUTO_INCREMENT column reports the sentinel go-mysql-server's
// AutoIncrementTable contract defines for exactly that condition.
//
// go-mysql-server builds information_schema.TABLES by calling
// PeekNextAutoIncrementValue on every AutoIncrementTable and aborts the whole
// iteration on any error that is not sql.ErrNoAutoIncrementCol. Without this
// match, information_schema.TABLES was empty for every database, so a MySQL
// client could not tell whether a table existed.
func TestAutoIncrementUnavailableError_IsNoAutoIncrementCol(t *testing.T) {
	err := error(&AutoIncrementUnavailableError{Table: "widgets"})

	if !errors.Is(err, sqle.ErrNoAutoIncrementCol) {
		t.Fatalf("errors.Is(%v, sql.ErrNoAutoIncrementCol) = false, want true", err)
	}

	// The typed error must still be recoverable, with its table name intact.
	var typed *AutoIncrementUnavailableError
	if !errors.As(err, &typed) {
		t.Fatal("errors.As must still recover *AutoIncrementUnavailableError")
	}
	if typed.Table != "widgets" {
		t.Errorf("Table = %q, want %q", typed.Table, "widgets")
	}
}

// TestAutoIncrementUnavailableError_MatchesSentinelMessage pins the other
// half of the go-mysql-server contract: SHOW CREATE TABLE tolerates this
// condition by comparing the rendered message against
// sql.ErrNoAutoIncrementCol.Error() rather than by errors.Is (see
// sql/rowexec/show_iters.go). A qrdb-specific message therefore made
// SHOW CREATE TABLE fail outright for every table without an AUTO_INCREMENT
// column, which is most of them.
func TestAutoIncrementUnavailableError_MatchesSentinelMessage(t *testing.T) {
	err := error(&AutoIncrementUnavailableError{Table: "widgets"})

	if err.Error() != sqle.ErrNoAutoIncrementCol.Error() {
		t.Fatalf("Error() = %q, want %q", err.Error(), sqle.ErrNoAutoIncrementCol.Error())
	}
}

func TestProviderErrorMessages(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"ReservedDatabaseName", &ReservedDatabaseNameError{Name: "qrdb"},
			"provider: database name is reserved: qrdb"},
		{"RelationalMVCCUnavailable", &RelationalMVCCUnavailableError{Table: "t1"},
			"provider: mvcc service unavailable for relational table: t1"},
		{"RewriteChunkConflict", &RewriteChunkConflictError{Database: "db", Name: "t1"},
			"provider: table db.t1: rewrite write-back chunk lost its compare-and-swap for an unexplained reason"},
		{"ForeignKeySchemaUnsupported", &ForeignKeySchemaUnsupportedError{Name: "fk1"},
			"provider: foreign key fk1: schema-qualified foreign keys are not supported"},
		{"ForeignKeyCrossDatabaseUnsupported", &ForeignKeyCrossDatabaseUnsupportedError{Name: "fk1", Database: "a", ParentDatabase: "b"},
			"provider: foreign key fk1: cross-database references are not supported (a -> b)"},
		{"ForeignKeyTableMismatch", &ForeignKeyTableMismatchError{Name: "fk1", Declared: "child", Table: "other"},
			"provider: foreign key fk1 declares table child but is being stored on other"},
		{"ForeignKeyActionUnsupported", &ForeignKeyActionUnsupportedError{Action: "SET DEFAULT"},
			"provider: unsupported foreign key referential action: SET DEFAULT"},
		{"TransactionServiceUnavailable", &TransactionServiceUnavailableError{Table: "t1"},
			"provider: transaction service unavailable for relational table: t1"},
		{"MixedTransactionalWrite", &MixedTransactionalWriteError{Relational: "r", NonTransactional: "n"},
			"provider: a statement cannot write both relational table r and non-transactional table n; write them in separate statements"},
		{"SequenceServiceUnavailable", &SequenceServiceUnavailableError{Table: "t1"},
			"provider: sequence service unavailable for relational table: t1"},
		{"RowKeyTooLarge", &RowKeyTooLargeError{Table: "t1", Size: 10, Max: 5},
			"provider: table t1: encoded key size 10 exceeds maximum 5"},
		{"RowValueTooLarge", &RowValueTooLargeError{Table: "t1", Size: 10, Max: 5},
			"provider: table t1: encoded row size 10 exceeds maximum 5"},
		{"RowTransactionTooLarge", &RowTransactionTooLargeError{Table: "t1", Size: 10, Max: 5},
			"provider: table t1: transaction size 10 exceeds maximum 5"},
		{"TransactionConflictRetriesExhausted", &TransactionConflictRetriesExhaustedError{Table: "t1"},
			"provider: table t1: exhausted retries resolving a transaction conflict"},
		{"NonTransactionalTable", &NonTransactionalTableError{Table: "t1"},
			"provider: table t1 does not support interactive transactions (autocommit only); issue this statement outside BEGIN/COMMIT"},
		{"TransactionSnapshotExpired", &TransactionSnapshotExpiredError{Requested: 3, Compacted: 7},
			"provider: transaction snapshot revision 3 has been compacted (earliest available: 7); rollback and retry"},
		{"WriteSetLimit", &WriteSetLimitError{Reason: "bytes", Size: 10, Max: 5},
			"provider: transaction write-set bytes 10 exceeds maximum 5"},
		{"SavepointNotFound", &SavepointNotFoundError{Name: "sp1"},
			"provider: savepoint not found: sp1"},
		{"CrossDatabaseTransaction", &CrossDatabaseTransactionError{Bound: "a", Requested: "b"},
			"provider: transaction already bound to database a; cannot also write to b"},
		{"ReadOnlyTransaction", &ReadOnlyTransactionError{},
			"provider: cannot write in a READ ONLY transaction"},
		{"SequencesUnavailable", &SequencesUnavailableError{Database: "db"},
			"provider: database db does not support sequences"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.err.Error())
		})
	}
}

func TestTransactionConflictError_Unwrap(t *testing.T) {
	inner := &service.TransactionConflictError{Key: "k1"}
	err := &TransactionConflictError{Err: inner}
	assert.Same(t, inner, err.Unwrap())
	assert.Nil(t, (&TransactionConflictError{}).Unwrap())
}
