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

package sdk

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// unsupportedSQLClient is returned by Client.SQL when the underlying
// transport does not implement transport.SQLProvider (or the client is
// closed). Its Query method always fails with a typed
// transport.NotImplementedError instead of the caller taking a nil-pointer
// panic on a nil transport.SQLClient.
type unsupportedSQLClient struct{}

// Query always returns a *transport.NotImplementedError.
func (unsupportedSQLClient) Query(ctx context.Context, database, query string) (*transport.SQLQueryResult, error) {
	return nil, &transport.NotImplementedError{Method: "SQL"}
}

// Compile-time interface check.
var _ transport.SQLClient = unsupportedSQLClient{}

// SQL returns a SQLClient for executing ad-hoc SQL queries against a named
// database. The transport must implement transport.SQLProvider; otherwise
// (or when the client is closed) the returned client is non-nil but every
// call to Query fails with a typed transport.NotImplementedError, following
// the same comma-ok nil-guard pattern as Audit while avoiding a nil-pointer
// footgun for callers who don't check for nil.
func (c *Client) SQL() transport.SQLClient {
	if c.closed.Load() {
		return unsupportedSQLClient{}
	}
	if p, ok := c.transport.(transport.SQLProvider); ok {
		return p.SQLClient()
	}
	return unsupportedSQLClient{}
}
