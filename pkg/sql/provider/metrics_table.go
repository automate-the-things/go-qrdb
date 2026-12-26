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

// metricsTableName is the reserved name of the time-series metrics table
// (OD-12 B).
const metricsTableName = "qrdb_ts_metrics"

// metricsSchema defines the SQL schema for the metrics table.
var metricsSchema = sqle.Schema{
	{
		Name:       "name",
		Type:       types.MustCreateString(sqltypes.VarChar, 1024, sqle.Collation_Default),
		Nullable:   false,
		PrimaryKey: true,
		Source:     metricsTableName,
	},
	{
		Name:     "tag_count",
		Type:     types.Int32,
		Nullable: true,
		Source:   metricsTableName,
	},
	{
		Name:     "point_count",
		Type:     types.Int64,
		Nullable: true,
		Source:   metricsTableName,
	},
}

// Compile-time interface assertion.
var _ sqle.Table = (*MetricsTable)(nil)

// MetricsTable implements sql.Table for time-series metric metadata.
// It exposes the metrics table schema for SQL queries that list
// available time-series metrics and their statistics.
//
// No database serves it: the table is withdrawn (see withdrawnTableEngines).
type MetricsTable struct{}

// NewMetricsTable creates a new MetricsTable.
func NewMetricsTable() *MetricsTable {
	return &MetricsTable{}
}

// Name returns the table name.
func (t *MetricsTable) Name() string {
	return metricsTableName
}

// String returns a human-readable description of the table.
func (t *MetricsTable) String() string {
	return metricsTableName
}

// Schema returns the table's column schema.
func (t *MetricsTable) Schema(_ *sqle.Context) sqle.Schema {
	return metricsSchema
}

// Collation returns the table's default collation.
func (t *MetricsTable) Collation() sqle.CollationID {
	return sqle.Collation_Default
}

// Partitions returns an iterator over the table's partitions. The
// metrics table uses a single partition.
func (t *MetricsTable) Partitions(_ *sqle.Context) (sqle.PartitionIter, error) {
	return sqle.PartitionsToPartitionIter(&metricsPartition{}), nil
}

// PartitionRows refuses the read: the engine is not readable over SQL, and
// an empty result would say it holds no data.
func (t *MetricsTable) PartitionRows(_ *sqle.Context, _ sqle.Partition) (sqle.RowIter, error) {
	return nil, withdrawnTableSQLError(metricsTableName)
}

// metricsPartition is a single-partition implementation for the
// metrics table.
type metricsPartition struct{}

// Key returns the partition key.
func (p *metricsPartition) Key() []byte {
	return []byte(metricsTableName)
}
