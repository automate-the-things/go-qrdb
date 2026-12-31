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
	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
)

// datapointsTableName is the reserved name of the time-series datapoints
// table (OD-12 B).
const datapointsTableName = "qrdb_ts_datapoints"

// datapointsSchema defines the SQL schema for the datapoints table.
var datapointsSchema = sqle.Schema{
	{
		Name:       "metric",
		Type:       types.MustCreateString(sqltypes.VarChar, 1024, sqle.Collation_Default),
		Nullable:   false,
		PrimaryKey: true,
		Source:     datapointsTableName,
	},
	{
		Name:       "timestamp",
		Type:       types.Int64,
		Nullable:   false,
		PrimaryKey: true,
		Source:     datapointsTableName,
	},
	{
		Name:     "value",
		Type:     types.Float64,
		Nullable: false,
		Source:   datapointsTableName,
	},
	{
		Name:     "tags",
		Type:     types.JSON,
		Nullable: true,
		Source:   datapointsTableName,
	},
}

// Compile-time interface assertion.
var _ sqle.Table = (*DatapointsTable)(nil)

// DatapointsTable implements sql.Table for time-series data points.
// It exposes the datapoints table schema for SQL queries against the
// QRDB time-series storage layer.
//
// No database serves it: the table is withdrawn (see withdrawnTableEngines).
type DatapointsTable struct{}

// NewDatapointsTable creates a new DatapointsTable.
func NewDatapointsTable() *DatapointsTable {
	return &DatapointsTable{}
}

// Name returns the table name.
func (t *DatapointsTable) Name() string {
	return datapointsTableName
}

// String returns a human-readable description of the table.
func (t *DatapointsTable) String() string {
	return datapointsTableName
}

// Schema returns the table's column schema.
func (t *DatapointsTable) Schema(_ *sqle.Context) sqle.Schema {
	return datapointsSchema
}

// Collation returns the table's default collation.
func (t *DatapointsTable) Collation() sqle.CollationID {
	return sqle.Collation_Default
}

// Partitions returns an iterator over the table's partitions. The
// datapoints table uses a single partition.
func (t *DatapointsTable) Partitions(_ *sqle.Context) (sqle.PartitionIter, error) {
	return sqle.PartitionsToPartitionIter(&datapointsPartition{}), nil
}

// PartitionRows refuses the read: the engine is not readable over SQL, and
// an empty result would say it holds no data.
func (t *DatapointsTable) PartitionRows(_ *sqle.Context, _ sqle.Partition) (sqle.RowIter, error) {
	return nil, withdrawnTableSQLError(datapointsTableName)
}

// datapointsPartition is a single-partition implementation for the
// datapoints table.
type datapointsPartition struct{}

// Key returns the partition key.
func (p *datapointsPartition) Key() []byte {
	return []byte(datapointsTableName)
}
