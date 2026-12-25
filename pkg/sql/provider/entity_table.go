//go:build qrdb_sql

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/jeremyhahn/go-qrdb/internal/entityindex"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Compile-time interface assertions.
var (
	_ sqle.Table                 = (*EntityTable)(nil)
	_ sqle.InsertableTable       = (*EntityTable)(nil)
	_ sqle.DeletableTable        = (*EntityTable)(nil)
	_ sqle.ReplaceableTable      = (*EntityTable)(nil)
	_ sqle.UpdatableTable        = (*EntityTable)(nil)
	_ sqle.IndexAddressableTable = (*EntityTable)(nil)
	_ sqle.IndexedTable          = (*EntityTable)(nil)
)

// EntityTable implements sql.Table for a registered entity type. Each entity
// type is exposed as a SQL table with an _id BIGINT UNSIGNED primary key and
// columns derived from the entity's Registration field metadata. Rows are
// keyed under prefix, which the caller (Database.GetTableInsensitive)
// computes — typically the composite "<tenant>/<db>/" physical namespace
// (see tenant.ComposeNamespace) that REST/gRPC/QUIC/Unix/MCP use, so
// entities written through the DAO/service layer for a given (tenant, db)
// are visible to SQL sessions scoped to that same (tenant, db), and vice
// versa; or the empty string when kvSvc is already scoped to the desired
// namespace. When indexSvc is non-nil, the query planner may accelerate
// WHERE clause evaluation using QRDB secondary indexes built from fields
// marked Indexed in the Registration.
type EntityTable struct {
	kvSvc      service.KVServicer
	prefix     string
	reg        *entity.Registration
	schema     sqle.Schema
	fieldOrder []string            // JSON field names in column order (excluding _id)
	indexSvc   index.IndexServicer // nil when index acceleration is not available
}

// NewEntityTable creates a new EntityTable backed by the given KV service
// and described by the entity Registration. Every key the table reads or
// writes is composed with prefix; pass the empty string when kvSvc is
// already scoped to the desired namespace. The SQL schema is derived from
// reg.Fields. The optional indexSvc enables secondary index acceleration
// for WHERE clause evaluation on Indexed fields. It must cover the same scope
// as kvSvc: its index names and the keys it returns both begin with prefix.
func NewEntityTable(
	kvSvc service.KVServicer,
	prefix string,
	reg *entity.Registration,
	indexSvc index.IndexServicer,
) *EntityTable {
	schema, fieldOrder := buildEntitySchema(reg)
	return &EntityTable{
		kvSvc:      kvSvc,
		prefix:     prefix,
		reg:        reg,
		schema:     schema,
		fieldOrder: fieldOrder,
		indexSvc:   indexSvc,
	}
}

// Name returns the table name (the entity type name from the Registration).
func (t *EntityTable) Name() string {
	return t.reg.EntityType
}

// String returns a human-readable description.
func (t *EntityTable) String() string {
	return t.reg.EntityType
}

// Schema returns the SQL schema for this entity table.
func (t *EntityTable) Schema(_ *sqle.Context) sqle.Schema {
	return t.schema
}

// Collation returns the table's default collation.
func (t *EntityTable) Collation() sqle.CollationID {
	return sqle.Collation_Default
}

// Partitions returns a single-partition iterator.
func (t *EntityTable) Partitions(_ *sqle.Context) (sqle.PartitionIter, error) {
	return sqle.PartitionsToPartitionIter(&collectionPartition{}), nil
}

// PartitionRows returns a row iterator over the entities in the given
// partition. For a standard collectionPartition it performs a prefix scan
// over the entity type's key space. For an indexedPartition it fetches only
// the entities whose keys were returned by the index lookup.
func (t *EntityTable) PartitionRows(ctx *sqle.Context, part sqle.Partition) (sqle.RowIter, error) {
	if ip, ok := part.(*indexedPartition); ok {
		return t.indexedPartitionRows(ctx, ip)
	}
	return t.fullScanRows(ctx)
}

// fullScanRows performs a prefix scan over all entities of this type stored
// in the KV service under the table's namespace prefix.
func (t *EntityTable) fullScanRows(ctx *sqle.Context) (sqle.RowIter, error) {
	prefix := t.prefix + t.reg.EntityType + "/"
	data, err := t.kvSvc.Scan(ctx, prefix)
	if err != nil {
		return nil, err
	}

	rows := make([]sqle.Row, 0, len(data))
	for _, raw := range data {
		e, err := t.reg.UnmarshalFunc(raw)
		if err != nil {
			// Skip malformed entries; do not propagate to the SQL layer.
			continue
		}
		rows = append(rows, t.entityToRow(e))
	}

	return &indexedRowIter{rows: rows}, nil
}

// indexedPartitionRows fetches only the entities whose keys are held in the
// indexed partition, performing a point lookup per entity key. The index
// holds the keys as the KV service stores them, "{prefix}{entityType}/{id}",
// so they are read as they are. A key outside this table's key space is not
// one of its rows and is skipped.
func (t *EntityTable) indexedPartitionRows(ctx *sqle.Context, ip *indexedPartition) (sqle.RowIter, error) {
	tablePrefix := t.prefix + t.reg.EntityType + "/"
	rows := make([]sqle.Row, 0, len(ip.keys))
	for _, rawKey := range ip.keys {
		key := string(rawKey)
		if !strings.HasPrefix(key, tablePrefix) {
			continue
		}
		raw, err := t.kvSvc.Get(ctx, key)
		if err != nil {
			// The entity may have been deleted after the index lookup. Any
			// other failure would report a partial result as the whole one.
			var notFound *service.KeyNotFoundError
			if errors.As(err, &notFound) {
				continue
			}
			return nil, fmt.Errorf("read an indexed row of table %s: %w", t.reg.EntityType, err)
		}
		e, err := t.reg.UnmarshalFunc(raw)
		if err != nil {
			// Skip malformed entries, as the full scan does.
			continue
		}
		rows = append(rows, t.entityToRow(e))
	}
	return &indexedRowIter{rows: rows}, nil
}

// entityToRow converts a typed entity (any) to a SQL row using reflection.
// row[0] is the primary-key field value. Subsequent columns map to fieldOrder
// in alphabetical order. Complex types (maps, slices, structs) are
// JSON-serialized to a string value.
func (t *EntityTable) entityToRow(e any) sqle.Row {
	rv := reflect.ValueOf(e)
	for rv.Kind() == reflect.Pointer {
		rv = rv.Elem()
	}

	row := make(sqle.Row, 1+len(t.fieldOrder))
	row[0] = reflectFieldByGoName(rv, t.reg.IDFieldGo)

	// Build a lookup from JSONName → FieldMeta for O(1) access.
	metaByJSON := make(map[string]entity.FieldMeta, len(t.reg.Fields))
	for _, f := range t.reg.Fields {
		metaByJSON[f.JSONName] = f
	}

	for i, jsonName := range t.fieldOrder {
		meta, ok := metaByJSON[jsonName]
		if !ok {
			row[i+1] = nil
			continue
		}
		fv := rv.FieldByName(meta.GoName)
		if !fv.IsValid() {
			row[i+1] = nil
			continue
		}
		row[i+1] = coerceReflectToSQL(fv)
	}
	return row
}

// reflectFieldByGoName returns the Go value of the struct field with the
// given name, converted to a SQL-compatible type. Returns nil on failure.
func reflectFieldByGoName(rv reflect.Value, name string) any {
	fv := rv.FieldByName(name)
	if !fv.IsValid() {
		return nil
	}
	return coerceReflectToSQL(fv)
}

// coerceReflectToSQL converts a reflect.Value to a SQL-compatible Go value.
// Complex types (maps, slices that are not []byte, structs) are
// JSON-marshaled to a string.
func coerceReflectToSQL(fv reflect.Value) any {
	if !fv.IsValid() {
		return nil
	}
	iface := fv.Interface()
	switch fv.Kind() {
	case reflect.Map, reflect.Struct:
		data, err := json.Marshal(iface)
		if err != nil {
			return nil
		}
		return string(data)
	case reflect.Slice:
		// []byte passes through as-is; other slices become JSON.
		if fv.Type().Elem().Kind() == reflect.Uint8 {
			return iface
		}
		data, err := json.Marshal(iface)
		if err != nil {
			return nil
		}
		return string(data)
	case reflect.Pointer:
		if fv.IsNil() {
			return nil
		}
		return coerceReflectToSQL(fv.Elem())
	default:
		return iface
	}
}

// ---------------------------------------------------------------------------
// IndexAddressableTable implementation
// ---------------------------------------------------------------------------

// GetIndexes builds SQL index descriptors from the Registration fields that
// carry Indexed == true and whose index, by the name the DAO registers it
// under, the index service holds. When there is no index subsystem -- no
// IndexServicer, or a node whose state machine was built without one -- an
// empty slice is returned and the query planner falls back to full table
// scans. A field whose index cannot answer a SQL comparison is not offered
// either (sqlIndexType).
func (t *EntityTable) GetIndexes(ctx *sqle.Context) ([]sqle.Index, error) {
	if t.indexSvc == nil {
		return nil, nil
	}
	names, err := t.indexSvc.ListIndexes(ctx)
	if err != nil {
		var notConfigured *service.SubsystemNotConfiguredError
		if errors.As(err, &notConfigured) {
			return nil, nil
		}
		return nil, fmt.Errorf("list the indexes of table %s: %w", t.reg.EntityType, err)
	}

	var indexes []sqle.Index
	for _, field := range t.reg.Fields {
		fieldType, ok := t.sqlIndexType(field)
		if !ok || !slices.Contains(names, t.indexName(field)) {
			continue
		}
		indexes = append(indexes, newQRDBIndex(
			t.reg.Database,
			t.reg.EntityType,
			field.JSONName,
			fieldType,
			field.Unique,
		))
	}
	return indexes, nil
}

// indexName returns the name the index service holds the field's index under:
// the name the DAO registers (entityindex.Name), in the table's namespace.
func (t *EntityTable) indexName(field entity.FieldMeta) string {
	return t.prefix + entityindex.Name(t.reg.Database, t.reg.EntityType, field.GoName)
}

// jsonCodec is the codec whose records the engine indexes: it reads the field
// out of the stored JSON document.
const jsonCodec = "json"

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// sqlIndexType returns the qrdbIndex type of the field's index. It reports
// false for a field whose index does not order values as the SQL column does,
// so a query on it scans the table:
//
//   - a field that is not indexed, or is the primary key, whose column is
//     "_id" and not the field's name;
//   - a record that is not stored as JSON, which the engine never indexes;
//   - a field that writes its own JSON or text form: the index holds that
//     form, the column the field's value;
//   - a kind indexed by its JSON text without being a string (bool, time,
//     struct, slice, pointer to a number), and float32, whose stored text is
//     not the text of the float64 the comparison uses.
func (t *EntityTable) sqlIndexType(field entity.FieldMeta) (string, bool) {
	if !field.Indexed || field.IsPrimaryKey || field.GoType == nil || t.reg.CodecType != jsonCodec {
		return "", false
	}
	base := field.GoType
	if base.Kind() == reflect.Pointer && base.Elem().Kind() == reflect.String {
		base = base.Elem()
	}
	if pt := reflect.PointerTo(base); pt.Implements(jsonMarshalerType) || pt.Implements(textMarshalerType) {
		return "", false
	}
	switch base.Kind() {
	case reflect.String:
		return "string", true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return "int64", true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "uint64", true
	case reflect.Float64:
		return "float64", true
	default:
		return "", false
	}
}

// IndexedAccess returns the table itself as an IndexedTable for the given
// lookup. EntityTable serves as both IndexAddressable and IndexedTable since
// it implements LookupPartitions.
func (t *EntityTable) IndexedAccess(_ *sqle.Context, _ sqle.IndexLookup) sqle.IndexedTable {
	return t
}

// PreciseMatch reports false: a lookup can return more rows than the predicate
// matches, so the engine applies the filter to them. A case-insensitive index
// answers for every spelling of the value, a range the index cannot answer is
// a full scan, and a row can change between the index lookup and its read.
func (t *EntityTable) PreciseMatch() bool { return false }

// LookupPartitions returns a PartitionIter containing the pre-resolved entity
// keys from the index lookup. The returned partition is consumed by
// PartitionRows to fetch only the matching entities instead of scanning the
// entire entity key space. A range the index cannot answer in full
// (indexAnswersRange) is served by the full scan.
func (t *EntityTable) LookupPartitions(ctx *sqle.Context, lookup sqle.IndexLookup) (sqle.PartitionIter, error) {
	if t.indexSvc == nil || lookup.IsEmpty() {
		return t.Partitions(ctx)
	}

	qIdx, ok := lookup.Index.(*qrdbIndex)
	if !ok {
		return t.Partitions(ctx)
	}

	pos := slices.IndexFunc(t.reg.Fields, func(f entity.FieldMeta) bool {
		return f.JSONName == qIdx.firstColumn()
	})
	if pos < 0 {
		return t.Partitions(ctx)
	}
	field := t.reg.Fields[pos]
	fieldType, ok := t.sqlIndexType(field)
	if !ok {
		return t.Partitions(ctx)
	}

	ranges := lookup.Ranges.ToRanges()
	for _, r := range ranges {
		if !indexAnswersRange(r, fieldType != "string", field.CaseSensitive) {
			return t.Partitions(ctx)
		}
	}
	keys, err := translateRanges(ctx, t.indexSvc, t.indexName(field), ranges)
	if err != nil {
		return nil, &IndexLookupError{IndexName: qIdx.id, Err: err}
	}

	return sqle.PartitionsToPartitionIter(&indexedPartition{keys: keys}), nil
}

// ---------------------------------------------------------------------------
// DML accessors
// ---------------------------------------------------------------------------

// Inserter returns a RowInserter for the entity table.
func (t *EntityTable) Inserter(_ *sqle.Context) sqle.RowInserter {
	return &entityWriter{
		kvSvc:      t.kvSvc,
		prefix:     t.prefix,
		reg:        t.reg,
		fieldOrder: t.fieldOrder,
	}
}

// Deleter returns a RowDeleter for the entity table.
func (t *EntityTable) Deleter(_ *sqle.Context) sqle.RowDeleter {
	return &entityWriter{
		kvSvc:      t.kvSvc,
		prefix:     t.prefix,
		reg:        t.reg,
		fieldOrder: t.fieldOrder,
	}
}

// Updater returns a RowUpdater for the entity table.
func (t *EntityTable) Updater(_ *sqle.Context) sqle.RowUpdater {
	return &entityWriter{
		kvSvc:      t.kvSvc,
		prefix:     t.prefix,
		reg:        t.reg,
		fieldOrder: t.fieldOrder,
	}
}

// Replacer returns a RowReplacer for the entity table.
func (t *EntityTable) Replacer(_ *sqle.Context) sqle.RowReplacer {
	return &entityWriter{
		kvSvc:      t.kvSvc,
		prefix:     t.prefix,
		reg:        t.reg,
		fieldOrder: t.fieldOrder,
	}
}

// ---------------------------------------------------------------------------
// Schema builder
// ---------------------------------------------------------------------------

// buildEntitySchema constructs a sqle.Schema from a Registration's field
// metadata. Column 0 is always _id BIGINT UNSIGNED PRIMARY KEY NOT NULL.
// Remaining columns are derived from non-PK fields sorted alphabetically by
// JSONName for deterministic column order. Returns the schema and the ordered
// list of JSON field names (excluding _id).
func buildEntitySchema(reg *entity.Registration) (sqle.Schema, []string) {
	schema := sqle.Schema{
		{
			Name:       "_id",
			Type:       types.Uint64,
			Nullable:   false,
			PrimaryKey: true,
			Source:     reg.EntityType,
		},
	}

	// Collect non-PK fields and sort them alphabetically for determinism.
	nonPK := make([]entity.FieldMeta, 0, len(reg.Fields))
	for _, f := range reg.Fields {
		if f.IsPrimaryKey {
			continue
		}
		nonPK = append(nonPK, f)
	}
	sort.Slice(nonPK, func(i, j int) bool {
		return nonPK[i].JSONName < nonPK[j].JSONName
	})

	fieldOrder := make([]string, 0, len(nonPK))
	for _, f := range nonPK {
		colType := entitySQLType(f)
		schema = append(schema, &sqle.Column{
			Name:     f.JSONName,
			Type:     colType,
			Nullable: true,
			Source:   reg.EntityType,
		})
		fieldOrder = append(fieldOrder, f.JSONName)
	}

	return schema, fieldOrder
}

// entitySQLType maps an entity.FieldMeta to the corresponding go-mysql-server
// SQL type using entity.GoTypeToSQLType for the full type-to-string mapping.
func entitySQLType(f entity.FieldMeta) sqle.Type {
	sqlTypeStr := entity.GoTypeToSQLType(f.GoType)
	switch sqlTypeStr {
	case "BIGINT UNSIGNED":
		return types.Uint64
	case "BIGINT":
		return types.Int64
	case "DOUBLE":
		return types.Float64
	case "BOOLEAN":
		return types.Boolean
	case "BLOB":
		return types.MustCreateBinary(sqltypes.Blob, 0)
	case "DATETIME":
		return types.Datetime
	case "JSON":
		return types.JSON
	default: // VARCHAR
		return types.MustCreateString(sqltypes.VarChar, 65535, sqle.Collation_Default)
	}
}

// ---------------------------------------------------------------------------
// entityWriter
// ---------------------------------------------------------------------------

// entityWriter implements sql.RowInserter, sql.RowDeleter, sql.RowUpdater,
// and sql.RowReplacer by delegating to the KV service layer using reflection
// to marshal/unmarshal entity structs.
type entityWriter struct {
	kvSvc      service.KVServicer
	prefix     string
	reg        *entity.Registration
	fieldOrder []string
}

// Compile-time interface assertions.
var (
	_ sqle.RowInserter = (*entityWriter)(nil)
	_ sqle.RowDeleter  = (*entityWriter)(nil)
	_ sqle.RowUpdater  = (*entityWriter)(nil)
	_ sqle.RowReplacer = (*entityWriter)(nil)
)

// StatementBegin is called before the first operation of a statement.
func (w *entityWriter) StatementBegin(ctx *sqle.Context) {
	// Entity operations are applied immediately; no batching required. See
	// noteNonTransactionalWriter.
	noteNonTransactionalWriter(ctx, w.reg.EntityType)
}

// DiscardChanges is called if a statement encounters an error.
func (w *entityWriter) DiscardChanges(_ *sqle.Context, _ error) error {
	// Entity operations are applied immediately; nothing to discard.
	return nil
}

// StatementComplete is called after the last operation of a statement.
func (w *entityWriter) StatementComplete(_ *sqle.Context) error {
	// Entity operations are applied immediately; nothing to finalize.
	return nil
}

// Close finalizes the write operation.
func (w *entityWriter) Close(_ *sqle.Context) error {
	return nil
}

// Insert inserts an entity from a SQL row. Column 0 is _id (uint64),
// remaining columns map to fieldOrder using the Registration's field metadata.
func (w *entityWriter) Insert(ctx *sqle.Context, row sqle.Row) error {
	if err := requireAutocommit(ctx, w.reg.EntityType); err != nil {
		return err
	}
	id, err := extractDocID(row)
	if err != nil {
		return err
	}

	e := w.reg.NewFunc()
	ev := reflect.ValueOf(e)
	for ev.Kind() == reflect.Pointer {
		ev = ev.Elem()
	}

	// Set the primary-key field.
	pkField := ev.FieldByName(w.reg.IDFieldGo)
	if pkField.IsValid() && pkField.CanSet() {
		pkField.SetUint(id)
	}

	// Build a lookup from JSONName → FieldMeta.
	metaByJSON := make(map[string]entity.FieldMeta, len(w.reg.Fields))
	for _, f := range w.reg.Fields {
		metaByJSON[f.JSONName] = f
	}

	// Set field values from the SQL row.
	for i, jsonName := range w.fieldOrder {
		colIdx := i + 1 // skip _id at index 0
		if colIdx >= len(row) || row[colIdx] == nil {
			continue
		}
		meta, ok := metaByJSON[jsonName]
		if !ok {
			continue
		}
		fv := ev.FieldByName(meta.GoName)
		if !fv.IsValid() || !fv.CanSet() {
			continue
		}
		setFieldFromSQL(fv, row[colIdx])
	}

	data, err := w.reg.MarshalFunc(e)
	if err != nil {
		return &InvalidValueError{Reason: "marshal failed: " + err.Error()}
	}

	key := w.prefix + fmt.Sprintf("%s/%s", w.reg.EntityType, strconv.FormatUint(id, 10))
	return w.kvSvc.Put(ctx, key, data)
}

// Delete deletes an entity by _id from column 0.
func (w *entityWriter) Delete(ctx *sqle.Context, row sqle.Row) error {
	if err := requireAutocommit(ctx, w.reg.EntityType); err != nil {
		return err
	}
	id, err := extractDocID(row)
	if err != nil {
		return err
	}
	key := w.prefix + fmt.Sprintf("%s/%s", w.reg.EntityType, strconv.FormatUint(id, 10))
	return w.kvSvc.Delete(ctx, key)
}

// Update updates an entity. Deletes the old key if the ID changed, then
// inserts the new entity under the new key.
func (w *entityWriter) Update(ctx *sqle.Context, old sqle.Row, newRow sqle.Row) error {
	if err := requireAutocommit(ctx, w.reg.EntityType); err != nil {
		return err
	}
	oldID, err := extractDocID(old)
	if err != nil {
		return err
	}
	newID, err := extractDocID(newRow)
	if err != nil {
		return err
	}

	if oldID != newID {
		oldKey := w.prefix + fmt.Sprintf("%s/%s", w.reg.EntityType, strconv.FormatUint(oldID, 10))
		// Best-effort deletion of the old key; ignore errors.
		_ = w.kvSvc.Delete(ctx, oldKey)
	}

	return w.Insert(ctx, newRow)
}

// setFieldFromSQL sets a struct field's value from a SQL row value, handling
// type coercion between SQL engine types and Go types via reflection.
func setFieldFromSQL(fv reflect.Value, val any) {
	if val == nil {
		return
	}
	rv := reflect.ValueOf(val)

	// If the types are directly assignable, use that path first.
	if rv.Type().AssignableTo(fv.Type()) {
		fv.Set(rv)
		return
	}

	// Attempt conversion between compatible numeric/string types.
	if rv.Type().ConvertibleTo(fv.Type()) {
		fv.Set(rv.Convert(fv.Type()))
		return
	}

	// Handle cross-type numeric coercions from SQL engine representations.
	switch fv.Kind() { //nolint:exhaustive // only numeric + string conversions needed
	case reflect.Uint64, reflect.Uint, reflect.Uint32, reflect.Uint16, reflect.Uint8:
		switch v := val.(type) {
		case int64:
			fv.SetUint(uint64(v)) //nolint:gosec // G115: SQL engine may pass int64
		case float64:
			fv.SetUint(uint64(v)) //nolint:gosec // G115: SQL engine may pass float64
		case string:
			if u, err := strconv.ParseUint(v, 10, 64); err == nil {
				fv.SetUint(u)
			}
		}
	case reflect.Int64, reflect.Int, reflect.Int32, reflect.Int16, reflect.Int8:
		switch v := val.(type) {
		case uint64:
			fv.SetInt(int64(v)) //nolint:gosec // G115: safe for typical entity ID ranges
		case float64:
			fv.SetInt(int64(v))
		case string:
			if i, err := strconv.ParseInt(v, 10, 64); err == nil {
				fv.SetInt(i)
			}
		}
	case reflect.Float64, reflect.Float32:
		switch v := val.(type) {
		case int64:
			fv.SetFloat(float64(v))
		case uint64:
			fv.SetFloat(float64(v))
		case string:
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				fv.SetFloat(f)
			}
		}
	case reflect.String:
		switch v := val.(type) {
		case []byte:
			fv.SetString(string(v))
		default:
			fv.SetString(fmt.Sprintf("%v", val))
		}
	case reflect.Bool:
		switch v := val.(type) {
		case int8:
			fv.SetBool(v != 0)
		case int64:
			fv.SetBool(v != 0)
		case string:
			if b, err := strconv.ParseBool(v); err == nil {
				fv.SetBool(b)
			}
		}
	}
}
