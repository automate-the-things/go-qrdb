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
	"database/sql"
	"errors"
	"io"
	"testing"
)

// TestDSNParseError verifies DSNParseError implements error with correct message.
func TestDSNParseError(t *testing.T) {
	tests := []struct {
		name    string
		dsn     string
		reason  string
		wantMsg string
	}{
		{
			name:    "empty dsn",
			dsn:     "",
			reason:  "empty DSN",
			wantMsg: `driver: invalid DSN "": empty DSN`,
		},
		{
			name:    "with dsn and reason",
			dsn:     "bad://host",
			reason:  "some parse reason",
			wantMsg: `driver: invalid DSN "bad://host": some parse reason`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &DSNParseError{DSN: tt.dsn, Reason: tt.reason}
			var e error = err
			if e == nil {
				t.Fatal("expected non-nil error")
			}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestUnsupportedSchemeError verifies UnsupportedSchemeError implements error.
func TestUnsupportedSchemeError(t *testing.T) {
	tests := []struct {
		name    string
		scheme  string
		wantMsg string
	}{
		{
			name:    "unknown scheme",
			scheme:  "mysql",
			wantMsg: "driver: unsupported scheme: mysql",
		},
		{
			name:    "empty scheme",
			scheme:  "",
			wantMsg: "driver: unsupported scheme: ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &UnsupportedSchemeError{Scheme: tt.scheme}
			var e error = err
			if e == nil {
				t.Fatal("expected non-nil error")
			}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestConnClosedError verifies ConnClosedError implements error.
func TestConnClosedError(t *testing.T) {
	err := &ConnClosedError{}
	var e error = err
	if e == nil {
		t.Fatal("expected non-nil error")
	}
	want := "driver: connection is closed"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestTxDoneError verifies TxDoneError implements error.
func TestTxDoneError(t *testing.T) {
	err := &TxDoneError{}
	var e error = err
	if e == nil {
		t.Fatal("expected non-nil error")
	}
	want := "driver: transaction has already been committed or rolled back"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestBackendCreateError verifies BackendCreateError wraps the underlying error.
func TestBackendCreateError(t *testing.T) {
	inner := io.ErrUnexpectedEOF
	err := &BackendCreateError{Backend: "pebble", Err: inner}

	wantMsg := `driver: failed to create backend "pebble": unexpected EOF`
	if err.Error() != wantMsg {
		t.Errorf("Error() = %q, want %q", err.Error(), wantMsg)
	}

	if !errors.Is(err, inner) {
		t.Error("errors.Is should find inner error via Unwrap")
	}
}

// TestEngineInitError verifies EngineInitError wraps the underlying error.
func TestEngineInitError(t *testing.T) {
	inner := io.ErrClosedPipe
	err := &EngineInitError{Err: inner}

	wantMsg := "driver: failed to initialize SQL engine: io: read/write on closed pipe"
	if err.Error() != wantMsg {
		t.Errorf("Error() = %q, want %q", err.Error(), wantMsg)
	}

	if !errors.Is(err, inner) {
		t.Error("errors.Is should find inner error via Unwrap")
	}
}

// TestQueryExecError verifies QueryExecError wraps the underlying error.
func TestQueryExecError(t *testing.T) {
	inner := io.ErrUnexpectedEOF
	err := &QueryExecError{Query: "SELECT 1", Err: inner}

	wantMsg := "driver: query execution failed: unexpected EOF"
	if err.Error() != wantMsg {
		t.Errorf("Error() = %q, want %q", err.Error(), wantMsg)
	}

	if !errors.Is(err, inner) {
		t.Error("errors.Is should find inner error via Unwrap")
	}
}

// TestNetworkRequestError verifies NetworkRequestError message variants.
func TestNetworkRequestError(t *testing.T) {
	tests := []struct {
		name       string
		url        string
		statusCode int
		inner      error
		wantMsg    string
	}{
		{
			name:    "url only",
			url:     "http://localhost:8080/v1/sql/query",
			wantMsg: "driver: network request to http://localhost:8080/v1/sql/query failed",
		},
		{
			name:       "with status code",
			url:        "http://host/path",
			statusCode: 500,
			wantMsg:    "driver: network request to http://host/path failed (status 500)",
		},
		{
			name:    "with inner error",
			url:     "http://host/path",
			inner:   io.EOF,
			wantMsg: "driver: network request to http://host/path failed: EOF",
		},
		{
			name:       "with status and inner",
			url:        "http://host/path",
			statusCode: 404,
			inner:      io.ErrUnexpectedEOF,
			wantMsg:    "driver: network request to http://host/path failed (status 404): unexpected EOF",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &NetworkRequestError{URL: tt.url, StatusCode: tt.statusCode, Err: tt.inner}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestNetworkRequestErrorUnwrap verifies Unwrap returns the wrapped error.
func TestNetworkRequestErrorUnwrap(t *testing.T) {
	inner := io.EOF
	err := &NetworkRequestError{URL: "http://host", Err: inner}
	if err.Unwrap() != inner {
		t.Errorf("Unwrap() = %v, want %v", err.Unwrap(), inner)
	}
	if !errors.Is(err, inner) {
		t.Error("errors.Is should find inner error via Unwrap")
	}
}

// TestUnsupportedArgumentTypeError verifies the message names the offending
// position and Go type, which is what makes an unbindable argument diagnosable.
func TestUnsupportedArgumentTypeError(t *testing.T) {
	tests := []struct {
		name    string
		ordinal int
		value   any
		wantMsg string
	}{
		{
			name:    "struct value",
			ordinal: 3,
			value:   struct{ A int }{},
			wantMsg: "driver: cannot bind argument 3 of type struct { A int }",
		},
		{
			name:    "map value",
			ordinal: 1,
			value:   map[string]int{},
			wantMsg: "driver: cannot bind argument 1 of type map[string]int",
		},
		{
			name:    "nil value",
			ordinal: 2,
			value:   nil,
			wantMsg: "driver: cannot bind argument 2 of type <nil>",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &UnsupportedArgumentTypeError{Ordinal: tt.ordinal, Value: tt.value}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestNamedParameterUnsupportedError verifies the message quotes the parameter
// name and points at the supported form.
func TestNamedParameterUnsupportedError(t *testing.T) {
	err := &NamedParameterUnsupportedError{Name: "tenant"}
	want := `driver: named parameter "tenant" is not supported; use positional ? placeholders`
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestParameterizedQueryUnsupportedError verifies the message names the scheme
// and how many arguments were refused.
func TestParameterizedQueryUnsupportedError(t *testing.T) {
	err := &ParameterizedQueryUnsupportedError{Scheme: "rest", Count: 2}
	want := "driver: rest connections cannot bind query parameters (2 supplied); " +
		"the network SQL API accepts a statement only"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestResultMetadataUnsupportedError verifies the message names the field.
func TestResultMetadataUnsupportedError(t *testing.T) {
	err := &ResultMetadataUnsupportedError{Field: "RowsAffected"}
	want := "driver: RowsAffected is not reported by the network SQL API"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestPrepareError verifies the message and that Unwrap exposes the cause.
func TestPrepareError(t *testing.T) {
	inner := io.EOF
	err := &PrepareError{Query: "SELECT ?", Err: inner}

	want := `driver: failed to prepare query "SELECT ?": EOF`
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
	if !errors.Is(err, inner) {
		t.Error("errors.Is should find the inner error via Unwrap")
	}

	bare := &PrepareError{Query: "SELECT 1"}
	if bare.Error() != `driver: failed to prepare query "SELECT 1"` {
		t.Errorf("Error() without inner = %q", bare.Error())
	}
}

// TestUnsupportedIsolationError verifies UnsupportedIsolationError message.
func TestUnsupportedIsolationError(t *testing.T) {
	tests := []struct {
		name    string
		level   sql.IsolationLevel
		wantMsg string
	}{
		{
			name:    "read uncommitted",
			level:   sql.LevelReadUncommitted,
			wantMsg: "driver: unsupported isolation level: " + sql.LevelReadUncommitted.String(),
		},
		{
			name:    "repeatable read",
			level:   sql.LevelRepeatableRead,
			wantMsg: "driver: unsupported isolation level: " + sql.LevelRepeatableRead.String(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &UnsupportedIsolationError{Level: tt.level}
			var e error = err
			if e == nil {
				t.Fatal("expected non-nil error")
			}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestConnectorClosedError verifies ConnectorClosedError implements error.
func TestConnectorClosedError(t *testing.T) {
	err := &ConnectorClosedError{}
	var e error = err
	if e == nil {
		t.Fatal("expected non-nil error")
	}
	want := "driver: connector is closed"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestNetworkResponseError verifies NetworkResponseError implements error.
func TestNetworkResponseError(t *testing.T) {
	tests := []struct {
		name    string
		message string
		wantMsg string
	}{
		{
			name:    "with message",
			message: "key not found",
			wantMsg: "driver: server error: key not found",
		},
		{
			name:    "empty message",
			message: "",
			wantMsg: "driver: server error: ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &NetworkResponseError{Message: tt.message}
			var e error = err
			if e == nil {
				t.Fatal("expected non-nil error")
			}
			if err.Error() != tt.wantMsg {
				t.Errorf("Error() = %q, want %q", err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestStmtClosedError verifies StmtClosedError implements error.
func TestStmtClosedError(t *testing.T) {
	err := &StmtClosedError{}
	var e error = err
	if e == nil {
		t.Fatal("expected non-nil error")
	}
	want := "driver: statement is closed"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// TestRowsClosedError verifies RowsClosedError implements error.
func TestRowsClosedError(t *testing.T) {
	err := &RowsClosedError{}
	var e error = err
	if e == nil {
		t.Fatal("expected non-nil error")
	}
	want := "driver: rows are closed"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}
