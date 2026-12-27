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

package grpc

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// SQLQuery executes an ad-hoc SQL query against a named database and
// returns the result set. Mirrors the REST POST /sql/query handler
// (handleSQLQuery): the database field is canonical, empty query/database
// are rejected, and the response shape is the same
// service.SQLQueryResult wire contract, just carried over protobuf instead
// of JSON.
func (s *qrdbServiceServer) SQLQuery(ctx context.Context, req *pb.SQLQueryRequest) (*pb.SQLQueryResponse, error) {
	if s.sqlSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "sql"})
	}

	if req.GetQuery() == "" {
		return nil, mapServiceError(&service.SQLEmptyQueryError{})
	}
	if req.GetDatabase() == "" {
		return nil, mapServiceError(&service.SQLEmptyDatabaseError{})
	}

	result, err := s.sqlSvc.Execute(ctx, req.GetDatabase(), req.GetQuery())
	if err != nil {
		return nil, mapServiceError(err)
	}

	return sqlQueryResultToProto(result), nil
}

// sqlQueryResultToProto converts a service.SQLQueryResult to its protobuf
// representation. Every cell in service.SQLQueryResult.Rows is already a
// pre-formatted string (see the SQLQueryResult doc comment), so each row
// converts directly to a map[string]string-backed SQLRow.
func sqlQueryResultToProto(r *service.SQLQueryResult) *pb.SQLQueryResponse {
	if r == nil {
		return &pb.SQLQueryResponse{}
	}

	rows := make([]*pb.SQLRow, len(r.Rows))
	for i, row := range r.Rows {
		values := make(map[string]string, len(row))
		for k, v := range row {
			if s, ok := v.(string); ok {
				values[k] = s
			}
		}
		rows[i] = &pb.SQLRow{Values: values}
	}

	return &pb.SQLQueryResponse{
		Columns:  r.Columns,
		Rows:     rows,
		RowCount: int64(r.RowCount),
		Duration: r.Duration,
	}
}
