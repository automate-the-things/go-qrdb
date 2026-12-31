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

// namespacesTableName is the reserved name of the vector namespaces table
// (OD-12 B).
const namespacesTableName = "qrdb_vector_namespaces"

// namespacesSchema defines the SQL schema for the namespaces table.
var namespacesSchema = sqle.Schema{
	{
		Name:       "name",
		Type:       types.MustCreateString(sqltypes.VarChar, 256, sqle.Collation_Default),
		Nullable:   false,
		PrimaryKey: true,
		Source:     namespacesTableName,
	},
	{
		Name:     "dimensions",
		Type:     types.Int32,
		Nullable: false,
		Source:   namespacesTableName,
	},
	{
		Name:     "distance",
		Type:     types.MustCreateString(sqltypes.VarChar, 32, sqle.Collation_Default),
		Nullable: true,
		Source:   namespacesTableName,
	},
	{
		Name:     "index_type",
		Type:     types.MustCreateString(sqltypes.VarChar, 32, sqle.Collation_Default),
		Nullable: true,
		Source:   namespacesTableName,
	},
}

// Compile-time interface assertion.
var _ sqle.Table = (*NamespacesTable)(nil)

// NamespacesTable implements sql.Table for vector namespace metadata.
// It exposes the namespaces table schema for SQL queries that list
// available vector namespaces and their configuration.
//
// No database serves it: the table is withdrawn (see withdrawnTableEngines).
type NamespacesTable struct{}

// NewNamespacesTable creates a new NamespacesTable.
func NewNamespacesTable() *NamespacesTable {
	return &NamespacesTable{}
}

// Name returns the table name.
func (t *NamespacesTable) Name() string {
	return namespacesTableName
}

// String returns a human-readable description of the table.
func (t *NamespacesTable) String() string {
	return namespacesTableName
}

// Schema returns the table's column schema.
func (t *NamespacesTable) Schema(_ *sqle.Context) sqle.Schema {
	return namespacesSchema
}

// Collation returns the table's default collation.
func (t *NamespacesTable) Collation() sqle.CollationID {
	return sqle.Collation_Default
}

// Partitions returns an iterator over the table's partitions. The
// namespaces table uses a single partition.
func (t *NamespacesTable) Partitions(_ *sqle.Context) (sqle.PartitionIter, error) {
	return sqle.PartitionsToPartitionIter(&namespacesPartition{}), nil
}

// PartitionRows refuses the read: the engine is not readable over SQL, and
// an empty result would say it holds no data.
func (t *NamespacesTable) PartitionRows(_ *sqle.Context, _ sqle.Partition) (sqle.RowIter, error) {
	return nil, withdrawnTableSQLError(namespacesTableName)
}

// namespacesPartition is a single-partition implementation for the
// namespaces table.
type namespacesPartition struct{}

// Key returns the partition key.
func (p *namespacesPartition) Key() []byte {
	return []byte(namespacesTableName)
}
