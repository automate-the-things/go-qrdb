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
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/internal/oneread"
)

// ---------------------------------------------------------------------------
// Foreign key catalog operations
//
// Foreign keys are stored on the declaring table's own catalog record
// (TableDef.ForeignKeys), so adding, dropping, and updating one is the same
// single-record compare-and-swap every other catalog mutation in this
// package is (see runCatalogCAS). Two things about foreign keys do not fit
// that record-local shape, and both are handled here rather than pushed
// onto callers:
//
//   - A constraint name is unique across the whole DATABASE in MySQL, not
//     merely across one table, so adding or renaming one has to consult
//     every table in the database.
//   - The reverse question -- "which constraints point AT this table?" --
//     is not answerable from the table's own record at all, for the same
//     reason.
//
// Both are answered with a single KVServicer.Scan over the catalog prefix
// (scanForeignKeys), not one Get per table, so they cost one round trip
// regardless of how many tables the database holds. That still makes them
// O(catalog size) in bytes transferred and in CPU to decode, which is the
// price of keeping the catalog normalized -- a denormalized parent->child
// index would be O(1) but would add an invariant that every add, drop,
// update, rename, and drop-table would have to maintain in lockstep.
//
// The SQL engine asks the reverse question about every table a write can
// reach through a constraint, so one UPDATE of a parent with five children
// asks it six times. Two things keep that affordable: the scan decodes only
// a record's name and constraints, and a caller that puts a oneread.Memo on
// its context -- the SQL provider does, for the length of one statement --
// has all its questions answered from one scan. A later question of that
// statement is refused when the constraints changed after the scan, and no
// answer is kept beyond the statement, so none is older than it.
// ---------------------------------------------------------------------------

// AddForeignKey appends a foreign key constraint to a table's catalog
// entry. See TableServicer.AddForeignKey.
//
// The parent table and its columns are deliberately NOT validated here.
// MySQL permits adding a constraint whose parent does not yet exist while
// foreign_key_checks is off, and the SQL engine -- which is the only layer
// that knows the session's foreign_key_checks setting -- performs that
// validation when it is on. Validating unconditionally here would make the
// off case impossible to express. The declaring table's own columns ARE
// validated, since they are knowable from this record alone and a
// constraint naming a column the table does not have is never valid.
func (s *TableService) AddForeignKey(ctx context.Context, req *CreateTableForeignKeyRequest) error {
	if err := validateTableRef(req.Database, req.Table); err != nil {
		return err
	}

	metaKey := tableMetadataKey(req.Database, req.Table)
	epochKey := tableCatalogEpochKey(req.Database)

	return s.runCatalogCAS(ctx, req.Database, req.Table, func() ([]Compare, []Op, error) {
		noRewrite, err := s.requireNoRewrite(ctx, req.Database, req.Table)
		if err != nil {
			return nil, nil, err
		}
		if err := s.requireForeignKeyNameAvailable(ctx, req.Database, req.ForeignKey.Name); err != nil {
			return nil, nil, err
		}

		rev, err := s.mvcc.GetRevision(ctx, metaKey)
		if err != nil {
			return nil, nil, absentAs(err, &TableNotFoundError{Database: req.Database, Name: req.Table})
		}
		var def TableDef
		if err := json.Unmarshal(rev.Value, &def); err != nil {
			return nil, nil, &TableMetadataError{Op: "unmarshal", Err: err}
		}

		if err := validateForeignKey(columnNameSet(&def), req.ForeignKey); err != nil {
			return nil, nil, err
		}

		def.ForeignKeys = append(def.ForeignKeys, req.ForeignKey)
		return foreignKeyCASOps(&def, metaKey, epochKey, rev.ModRevision, noRewrite)
	})
}

// DropForeignKey removes a foreign key constraint from a table's catalog
// entry. See TableServicer.DropForeignKey.
func (s *TableService) DropForeignKey(ctx context.Context, database, table, name string) error {
	if err := validateTableRef(database, table); err != nil {
		return err
	}
	if name == "" {
		return &TableInvalidNameError{Kind: "foreign key", Name: name, Reason: "must not be empty"}
	}

	metaKey := tableMetadataKey(database, table)
	epochKey := tableCatalogEpochKey(database)

	return s.runCatalogCAS(ctx, database, table, func() ([]Compare, []Op, error) {
		noRewrite, err := s.requireNoRewrite(ctx, database, table)
		if err != nil {
			return nil, nil, err
		}
		rev, err := s.mvcc.GetRevision(ctx, metaKey)
		if err != nil {
			return nil, nil, absentAs(err, &TableNotFoundError{Database: database, Name: table})
		}
		var def TableDef
		if err := json.Unmarshal(rev.Value, &def); err != nil {
			return nil, nil, &TableMetadataError{Op: "unmarshal", Err: err}
		}

		idx := findForeignKeyIndex(&def, name)
		if idx < 0 {
			return nil, nil, &TableForeignKeyNotFoundError{Database: database, Table: table, Name: name}
		}

		def.ForeignKeys = append(def.ForeignKeys[:idx:idx], def.ForeignKeys[idx+1:]...)
		return foreignKeyCASOps(&def, metaKey, epochKey, rev.ModRevision, noRewrite)
	})
}

// UpdateForeignKey replaces an existing foreign key constraint in place.
// See TableServicer.UpdateForeignKey.
//
// Replacing in place rather than as a drop-then-append keeps the table's
// constraint order stable, which matters because the SQL engine builds its
// per-statement enforcement plan by iterating that order.
func (s *TableService) UpdateForeignKey(ctx context.Context, req *UpdateTableForeignKeyRequest) error {
	if err := validateTableRef(req.Database, req.Table); err != nil {
		return err
	}
	if req.Name == "" {
		return &TableInvalidNameError{Kind: "foreign key", Name: req.Name, Reason: "must not be empty"}
	}

	metaKey := tableMetadataKey(req.Database, req.Table)
	epochKey := tableCatalogEpochKey(req.Database)
	renaming := !strings.EqualFold(req.Name, req.ForeignKey.Name)

	return s.runCatalogCAS(ctx, req.Database, req.Table, func() ([]Compare, []Op, error) {
		noRewrite, err := s.requireNoRewrite(ctx, req.Database, req.Table)
		if err != nil {
			return nil, nil, err
		}
		rev, err := s.mvcc.GetRevision(ctx, metaKey)
		if err != nil {
			return nil, nil, absentAs(err, &TableNotFoundError{Database: req.Database, Name: req.Table})
		}
		var def TableDef
		if err := json.Unmarshal(rev.Value, &def); err != nil {
			return nil, nil, &TableMetadataError{Op: "unmarshal", Err: err}
		}

		// The constraint being replaced is located before the new name is
		// checked, so that updating one that does not exist reports exactly
		// that rather than a name collision against some unrelated table.
		idx := findForeignKeyIndex(&def, req.Name)
		if idx < 0 {
			return nil, nil, &TableForeignKeyNotFoundError{Database: req.Database, Table: req.Table, Name: req.Name}
		}
		if err := validateForeignKey(columnNameSet(&def), req.ForeignKey); err != nil {
			return nil, nil, err
		}

		// Only a rename can collide: keeping the same name is by definition
		// still owned by the constraint being replaced.
		if renaming {
			if err := s.requireForeignKeyNameAvailable(ctx, req.Database, req.ForeignKey.Name); err != nil {
				return nil, nil, err
			}
		}

		def.ForeignKeys[idx] = req.ForeignKey
		return foreignKeyCASOps(&def, metaKey, epochKey, rev.ModRevision, noRewrite)
	})
}

// ReferencingForeignKeys returns every foreign key in database that names
// parent as its parent table. See TableServicer.ReferencingForeignKeys.
//
// Results are ordered by declaring table name, then by the declaring
// table's own constraint order, so repeated calls return the same list in
// the same order -- the SQL engine builds referential-action plans from
// this order, and a plan that reshuffled between statements would be
// needlessly hard to reason about.
//
// On a context that carries a oneread.Memo, every answer comes from the
// constraints the first question read. A TableDDLConflictError refuses a
// later question when those constraints have changed since, because the
// caller's earlier answers no longer describe the same catalog as the table
// definitions it has read meanwhile.
func (s *TableService) ReferencingForeignKeys(ctx context.Context, database, parent string) ([]TableForeignKey, error) {
	if err := validateTableRef(database, parent); err != nil {
		return nil, err
	}

	scanned := false
	catalog, err := oneread.Do(ctx, "foreign-keys/"+database, func() (foreignKeyCatalog, error) {
		scanned = true
		return s.scanForeignKeys(ctx, database)
	})
	if err != nil {
		return nil, err
	}
	if !scanned {
		if err := s.requireForeignKeysUnchanged(ctx, database, parent, catalog); err != nil {
			return nil, err
		}
	}

	var refs []TableForeignKey
	for _, d := range catalog.declared {
		if strings.EqualFold(d.ForeignKey.ParentTable, parent) {
			refs = append(refs, d)
		}
	}
	return refs, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// foreignKeyCASOps renders the compare-and-swap that commits a mutated
// definition: the definition itself, guarded on the ModRevision it was read
// at, plus the database's catalog epoch bump every other mutation performs.
func foreignKeyCASOps(def *TableDef, metaKey, epochKey string, modRevision int64, noRewrite Compare) ([]Compare, []Op, error) {
	def.UpdatedAt = time.Now().UTC()
	data, err := json.Marshal(def)
	if err != nil {
		return nil, nil, &TableMetadataError{Op: "marshal", Err: err}
	}
	compares := []Compare{
		{Key: []byte(metaKey), Target: CompareModRevision, Result: CompareEqual, ModRevision: modRevision},
		noRewrite,
	}
	ops := []Op{
		{Type: OpPut, Key: []byte(metaKey), Value: data},
		{Type: OpPut, Key: []byte(epochKey), Value: epochValue()},
	}
	return compares, ops, nil
}

// requireForeignKeysUnchanged refuses, with a TableDDLConflictError, to
// answer from kept when the constraints it holds are no longer the ones
// database declares.
//
// The catalog epoch kept was read at says so for the price of one key. It
// moves with every catalog mutation, though, a CREATE TABLE of an unrelated
// table included, so a moved epoch makes the constraints themselves be read
// again and compared.
func (s *TableService) requireForeignKeysUnchanged(ctx context.Context, database, parent string, kept foreignKeyCatalog) error {
	epoch, err := s.kv.Get(ctx, tableCatalogEpochKey(database))
	if err = absentAs(err, nil); err != nil {
		return &TableMetadataError{Op: "read catalog epoch", Err: err}
	}
	if bytes.Equal(epoch, kept.epoch) {
		return nil
	}
	current, err := s.scanForeignKeys(ctx, database)
	if err != nil {
		return err
	}
	if slices.EqualFunc(kept.declared, current.declared, sameForeignKey) {
		return nil
	}
	return &TableDDLConflictError{
		Database: database, Name: parent,
		Err: &TransactionConflictError{Key: tableCatalogEpochKey(database)},
	}
}

// sameForeignKey reports whether a and b are the same constraint of the same
// table. Resolved is left out: it records that the SQL engine has validated
// the constraint, which the engine notes while it plans the very statement
// that is asking, and it changes nothing about the rows a write reaches.
func sameForeignKey(a, b TableForeignKey) bool {
	a.ForeignKey.Resolved = b.ForeignKey.Resolved
	return reflect.DeepEqual(a, b)
}

// findForeignKeyIndex returns the position of the constraint named name
// (matched case-insensitively, as MySQL matches constraint names) in
// def.ForeignKeys, or -1 when none matches.
func findForeignKeyIndex(def *TableDef, name string) int {
	for i := range def.ForeignKeys {
		if strings.EqualFold(def.ForeignKeys[i].Name, name) {
			return i
		}
	}
	return -1
}

// requireForeignKeyNameAvailable reports TableForeignKeyAlreadyExistsError
// when name is already used by a constraint on ANY table in database.
//
// The check is a linearizable read taken inside the compare-and-swap's
// build function, so it is re-evaluated on every attempt, but it is not
// itself part of the transaction's compare set: making it atomic would
// require one compare per table in the database on every foreign key
// mutation. Two concurrent AddForeignKey calls against DIFFERENT tables
// using the SAME new name can therefore both succeed. Adding to the same
// table is fully serialized, as is every other mutation of one table's
// record.
func (s *TableService) requireForeignKeyNameAvailable(ctx context.Context, database, name string) error {
	if name == "" {
		return &TableInvalidNameError{Kind: "foreign key", Name: name, Reason: "must not be empty"}
	}

	catalog, err := s.scanForeignKeys(ctx, database)
	if err != nil {
		return err
	}
	for _, d := range catalog.declared {
		if strings.EqualFold(d.ForeignKey.Name, name) {
			return &TableForeignKeyAlreadyExistsError{Database: database, Table: d.Table, Name: name}
		}
	}
	return nil
}

// declaredForeignKeys is the part of a stored TableDef that
// scanForeignKeys needs. Decoding a record into it skips the columns,
// indexes and checks, which are most of the record.
type declaredForeignKeys struct {
	Name        string          `json:"name"`
	ForeignKeys []ForeignKeyDef `json:"foreign_keys"`
}

// foreignKeyCatalog is what one catalog scan says about a database's foreign
// keys: the constraints, and the catalog epoch they were read at (empty for
// a database whose catalog was never changed).
type foreignKeyCatalog struct {
	epoch    []byte
	declared []TableForeignKey
}

// scanForeignKeys reads every foreign key declared in database with a
// single catalog scan, sorted by metadata key (and therefore by declaring
// table name) and then by the table's own constraint order. The catalog
// prefix also holds each database's epoch key and each table's DDL journal
// key, which are filtered out the same way ListTables filters them. A
// record that does not decode fails the whole scan: its constraints are
// unknown, and leaving them out would let a write skip a referential check.
//
// A table with a rewrite in flight is included: the record under its
// metadata key is still its live definition (the rewrite's target lives in
// the journal, see AlterTable), so its declared constraints are current
// even though the table itself must not be served until the rewrite
// finishes.
func (s *TableService) scanForeignKeys(ctx context.Context, database string) (foreignKeyCatalog, error) {
	prefix := tableCatalogScanPrefix(database)
	entries, err := s.kv.Scan(ctx, prefix)
	if err != nil {
		return foreignKeyCatalog{}, &TableMetadataError{Op: "scan", Err: err}
	}

	epochKey := tableCatalogEpochKey(database)
	keys := make([]string, 0, len(entries))
	for key := range entries {
		if key == epochKey || strings.HasSuffix(key, tableDDLJournalSuffix) {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var declared []TableForeignKey
	for _, key := range keys {
		var table declaredForeignKeys
		if err := json.Unmarshal(entries[key], &table); err != nil {
			return foreignKeyCatalog{}, &TableMetadataError{Op: "unmarshal", Err: err}
		}
		for _, fk := range table.ForeignKeys {
			declared = append(declared, TableForeignKey{Table: table.Name, ForeignKey: fk})
		}
	}
	return foreignKeyCatalog{epoch: entries[epochKey], declared: declared}, nil
}

// validateForeignKey validates a foreign key definition against the
// declaring table: a well-formed constraint name, a well-formed parent
// table name, at least one column, an equal number of local and parent
// columns, and every local column present in colSet (a case-insensitively
// lower-cased set of the declaring table's column names).
func validateForeignKey(colSet map[string]struct{}, fk ForeignKeyDef) error {
	if err := validateIdentifier("foreign key", fk.Name); err != nil {
		return err
	}
	if err := validateIdentifier("table", fk.ParentTable); err != nil {
		return err
	}
	if len(fk.Columns) == 0 || len(fk.Columns) != len(fk.ParentColumns) {
		return &TableForeignKeyNoColumnsError{Name: fk.Name}
	}
	for _, c := range fk.Columns {
		if _, ok := colSet[strings.ToLower(c)]; !ok {
			return &TableForeignKeyColumnNotFoundError{Name: fk.Name, Column: c}
		}
	}
	return nil
}
