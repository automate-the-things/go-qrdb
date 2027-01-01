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

package service

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TableGenerationPinTTL is the longest a reader may use a table generation
// it resolved (TableDef.Generation) without re-proving it is still current.
//
// A statement or transaction resolves the table once and reads the rows and
// index entries of THAT generation for as long as it runs. After a TRUNCATE
// those keys are orphaned and ReclaimSweeper deletes them -- but only
// ReclaimQuiescence after it first observes the committed reclaim job, which
// is longer than this. The SQL layer (pkg/sql/provider) checks the pin's age
// after every read: a result read under a pin younger than this was complete
// before any reclamation of its generation could begin; an older pin is
// re-proven with one generation read, which either renews it or fails the
// statement with the typed, retryable *TableGenerationStaleError. No reader
// ever sees a partially reclaimed generation as a short or empty result.
const TableGenerationPinTTL = 10 * time.Second

// TableDataPrefix returns the key prefix enumerating a relational table's
// rows at the given generation -- the same physical key layout TableService
// itself proposes writes under (see tableDataPrefixFor in table_types.go).
// It is exported for the SQL data-plane read/write path (pkg/sql/provider,
// pkg/sql/catalog), which reads and writes row bytes directly through a
// KVServicer/MVCCKVServicer already scoped to the caller's (tenant,
// database) namespace by service.Registry, and therefore needs the same
// prefix scheme without depending on unexported TableService internals.
//
// generation must be the value TableDef.Generation held when the caller
// resolved the table (see GetTable), not a freshly re-read one: recomputing
// it per row is exactly the per-row consensus read go-qrdb#547 rules out.
func TableDataPrefix(database string, tableID, generation uint64) string {
	return tableDataPrefixFor(database, tableID, generation)
}

// TableGeneration reads a table's current generation directly through kv --
// the same plain, non-CAS read TableService.GetTable itself does internally
// (readGeneration), including that same "absent key means generation 0"
// contract for a table that has never been TRUNCATEd -- for a caller that
// already has a scoped KVServicer and a TableID but not a TableServicer.
// pkg/sql/provider is the caller, from two places: RelationalTable.
// checkGenerationStale, distinguishing a TRUNCATE race from an ordinary
// duplicate-key conflict after a DML statement's compare-and-swap fails; and
// the ALTER TABLE DROP/MODIFY COLUMN background rewrite, re-checking the
// generation as it writes re-encoded rows, since TRUNCATE racing an
// in-progress rewrite must fail the rewrite's stale attempt rather than let
// it write into a generation that is about to be reclaimed (go-qrdb#547).
// It is exported for the same reason TableDataPrefix/TableIndexPrefix are:
// reading it should not require depending on unexported TableService
// internals.
func TableGeneration(ctx context.Context, kv KVServicer, database string, tableID uint64) (uint64, error) {
	data, err := kv.Get(ctx, tableGenerationKey(database, tableID))
	if err != nil {
		if isKeyNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	if data == nil {
		return 0, nil
	}
	return decodeSequenceCounter(data), nil
}

// TableGenerationKey returns the key holding a table's current generation
// counter, for a caller that needs to name it directly -- e.g. to build a
// Compare that fences a DML commit on the generation it was planned under
// (see the RelationalTable.Insert-family doc comments in pkg/sql/provider).
// It is exported for the same reason TableDataPrefix/TableGeneration are.
func TableGenerationKey(database string, tableID uint64) string {
	return tableGenerationKey(database, tableID)
}

// EncodeTableGeneration encodes generation in the same 8-byte big-endian
// format TableService itself writes to TableGenerationKey, so a caller
// building a CompareValue Compare against that key (see TableGenerationKey)
// always compares against a byte-identical encoding.
func EncodeTableGeneration(generation uint64) []byte {
	return encodeSequenceCounter(generation)
}

// DecodeTableGeneration decodes a generation value in the same 8-byte
// big-endian format EncodeTableGeneration produces, for a caller that read
// a generation key's raw bytes directly (e.g. a buffered transaction
// detecting which registered generation fence went stale at commit time --
// see WriteSet.staleResolution in pkg/sql/provider) rather than through
// TableGeneration. A value shorter than 8 bytes, including absent (nil),
// decodes as 0, matching decodeSequenceCounter/TableGeneration.
func DecodeTableGeneration(data []byte) uint64 {
	return decodeSequenceCounter(data)
}

// TableIndexPrefix returns the key prefix enumerating one secondary index's
// entries for a relational table at the given generation -- the same
// physical key layout TableService itself proposes writes under (see
// tableIndexPrefixFor in table_types.go). It is exported for the same reason
// as TableDataPrefix, and generation carries the same contract.
func TableIndexPrefix(database string, tableID, generation, incarnation uint64) string {
	return tableIndexPrefixFor(database, tableID, generation, incarnation)
}

// The physical layouts of a table's rows and index entries (TableDef.Layout).
// Both address rows under TableDataPrefix(database, tableID, generation) and
// index entries under TableIndexPrefix(database, tableID, generation,
// incarnation); they differ in how a DATE, DATETIME or TIMESTAMP is counted.
const (
	// TableLayoutCurrent is the layout this build creates every table in:
	// row format version 2, dates in microseconds.
	TableLayoutCurrent uint32 = 2

	// TableLayoutNanoseconds is the previous release's layout: row format
	// version 1, dates in nanoseconds. Tables are created, written and read
	// in it only until the cluster feature featuregate.SQLDateMicroseconds
	// is active, so that no member of the previous release is handed a row
	// it refuses; from then on such a table is refused.
	TableLayoutNanoseconds uint32 = 1
)

// checkLayout refuses a definition written under a layout this TableService
// does not read. Reading a table older than TableLayoutNanoseconds would
// address keys that were never written -- an empty table -- and, since such a
// record carries no index incarnations, would make every one of its indexes
// share one keyspace. Reading a TableLayoutNanoseconds table by the current
// layout would search its date keys in the wrong unit and find nothing.
func (s *TableService) checkLayout(def *TableDef, database, name string) error {
	if def.Layout == TableLayoutCurrent || (def.Layout == TableLayoutNanoseconds && !s.currentLayoutActive()) {
		return nil
	}
	refused := *def
	return &TableLayoutUnsupportedError{Database: database, Name: name, TableID: def.TableID, Layout: def.Layout, Definition: &refused}
}

// currentLayoutActive reports whether tables are created in
// TableLayoutCurrent; see WithTableLayoutGate.
func (s *TableService) currentLayoutActive() bool {
	return s.layoutGate.Active == nil || s.layoutGate.Active()
}

// newTableLayout returns the layout a new table is created in, waiting at
// most s.layoutWait while the activation of the current one is pending.
func (s *TableService) newTableLayout(ctx context.Context) (uint32, error) {
	if s.currentLayoutActive() {
		return TableLayoutCurrent, nil
	}
	if s.layoutGate.Await == nil {
		return TableLayoutNanoseconds, nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, s.layoutWait)
	defer cancel()
	active, err := s.layoutGate.Await(waitCtx)
	switch {
	case err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded):
		return 0, &feature.NotActiveError{Feature: featuregate.SQLDateMicroseconds}
	case err != nil:
		return 0, err
	case active:
		return TableLayoutCurrent, nil
	default:
		return TableLayoutNanoseconds, nil
	}
}

// LegacyTableKeyPrefixes returns the prefixes a table written under the
// layout that shipped in v0.20.0 through v0.21.0 (TableDef.Layout 0) kept
// its rows and index entries under: rows at "__tbl:<db>:<tableID>/" and
// index entries at "__idx:<db>:<tableID>:<index name>/". It exists for one
// caller, DROP TABLE, so such a table can be dropped -- its data reclaimed --
// and re-created; nothing reads through these prefixes. Neither can overlap
// another table's keys: the TableID segment is terminated by "/" or ":".
func LegacyTableKeyPrefixes(database string, tableID uint64) []string {
	id := strconv.FormatUint(tableID, 10)
	return []string{
		tableDataPrefix + database + ":" + id + "/",
		tableIndexPrefix + database + ":" + id + ":",
	}
}

// TableMetadataKey returns the key holding a table's catalog record, for a
// caller that fences a commit on the definition it resolved (see
// TableDef.MetadataRevision). It is exported for the same reason as
// TableGenerationKey.
func TableMetadataKey(database, name string) string {
	return tableMetadataKey(database, name)
}

// TableIndexGenerationPrefix returns the prefix enumerating every secondary
// index entry of a relational table at the given generation, whatever the
// index's incarnation -- see tableIndexGenerationPrefixFor. It is exported for the
// same reason as TableDataPrefix.
func TableIndexGenerationPrefix(database string, tableID, generation uint64) string {
	return tableIndexGenerationPrefixFor(database, tableID, generation)
}

// autoIncrementSequencePrefix and rowIDSequencePrefix start the names of a
// table's own sequences; the table's ID, in decimal, ends them.
const (
	autoIncrementSequencePrefix = "__autoinc:"
	rowIDSequencePrefix         = "__rowid:"
)

// TableAutoIncrementSequenceName returns the SequenceServicer name backing a
// relational table's AUTO_INCREMENT column. It is derived from the table's
// immutable TableID rather than its current Name, so a RENAME TABLE (a pure
// catalog compare-and-swap that never touches row/index data -- see
// TableDataPrefix/TableIndexPrefix) also never disturbs the sequence's
// accumulated state. It is exported for the same reason as
// TableDataPrefix/TableIndexPrefix: the SQL data-plane write path
// (pkg/sql/provider) allocates AUTO_INCREMENT values directly through a
// SequenceServicer already scoped to the caller's (tenant, database)
// namespace, without depending on unexported TableService internals.
func TableAutoIncrementSequenceName(tableID uint64) string {
	return autoIncrementSequencePrefix + strconv.FormatUint(tableID, 10)
}

// TableRowIDSequenceName returns the SequenceServicer name backing the
// synthetic hidden row id of a relational table that declares no PRIMARY KEY
// (see pkg/sql/catalog's rowid.go). It is keyed by TableID for the same
// reason TableAutoIncrementSequenceName is, and lives under a distinct
// prefix from it because a keyless table may ALSO declare an AUTO_INCREMENT
// column: the two counters are independent and must never share storage.
func TableRowIDSequenceName(tableID uint64) string {
	return rowIDSequencePrefix + strconv.FormatUint(tableID, 10)
}
