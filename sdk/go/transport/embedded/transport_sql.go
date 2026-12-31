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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/internal/capabilitygate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sqlquery "github.com/jeremyhahn/go-qrdb/pkg/sql/query"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertions.
var (
	_ transport.SQLClient   = (*Transport)(nil)
	_ transport.SQLProvider = (*Transport)(nil)
)

// sqlSvc returns the transport's cached SQLServicer, building it on first
// use from t.kvSvc and t.dbSvc. Returns nil when either service is not
// configured.
//
// With a service registry (WithServiceRegistry) every query resolves the
// named database through it, as the network transports' SQL does: the
// database's own store, unprefixed, with its seal, ownership, quota and
// isolation applied. The engine runs on MVCC, leases and watches whether or
// not the node serves them to callers, so it takes the registry without its
// capability gate. With no registry the query reads t.kvSvc under the
// "<tenant>/<db>/" prefix.
func (t *Transport) sqlSvc() service.SQLServicer {
	t.sqlOnce.Do(func() {
		if t.kvSvc != nil && t.dbSvc != nil {
			t.sqlSvcCache = sqlquery.NewService(t.kvSvc, t.dbSvc, sqlquery.WithRegistry(capabilitygate.NodeRegistry(t.registry)))
		}
	})
	return t.sqlSvcCache
}

// Query executes an ad-hoc SQL query against a named database by
// delegating to the in-process SQL query service. Returns
// NilServiceError when no KV or database service has been configured.
func (t *Transport) Query(ctx context.Context, database, query string) (*transport.SQLQueryResult, error) {
	ctx, err := t.admit(ctx, "Query")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "Query"); err != nil {
		return nil, err
	}
	svc := t.sqlSvc()
	if svc == nil {
		return nil, &NilServiceError{Service: "SQLServicer"}
	}

	result, err := svc.Execute(ctx, database, query)
	if err != nil {
		return nil, err
	}

	return &transport.SQLQueryResult{
		Columns:  result.Columns,
		Rows:     result.Rows,
		RowCount: result.RowCount,
		Duration: result.Duration,
	}, nil
}

// SQLClient returns the embedded transport itself, which implements
// transport.SQLClient directly.
func (t *Transport) SQLClient() transport.SQLClient {
	return t
}
